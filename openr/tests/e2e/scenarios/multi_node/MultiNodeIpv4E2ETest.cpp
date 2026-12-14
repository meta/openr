/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/MultiNodeLab.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Node = MultiNodeLab::Node;
using Mode = MultiNodeLab::TransitMode;
using Call = MockNetlinkFibHandler::UnicastCall;
using Clock = std::chrono::steady_clock;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrlCpp>;

constexpr auto kTimeout = 30s;
constexpr auto kNoWriteWindow = 2s;
constexpr auto kOpenrClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kAIf[] = "a-b";
constexpr char kBIf[] = "b-a";
constexpr char kAAddress[] = "192.0.2.0/31";
constexpr char kBAddress[] = "192.0.2.1/31";
constexpr char kOtherSubnet[] = "192.0.2.8/31";
constexpr char kV4Prefix[] = "198.51.100.12/32";
constexpr char kV6Prefix[] = "2001:db8:b::12/128";

class TransitObserver {
 public:
  TransitObserver(std::uint16_t port, const char* localIf, const char* remoteIf)
      : localIf_{localIf}, remoteIf_{remoteIf} {
    constexpr int kRpcTimeoutMs = 5000;
    auto socket =
        folly::AsyncSocket::newSocket(&evb_, "::1", port, kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    ctrl_ = std::make_unique<Ctrl>(std::move(channel));
  }

  bool
  hasAddresses(const char* linkLocal, const char* v4 = nullptr) {
    thrift::DumpLinksReply links;
    ctrl_->sync_getInterfaces(links);
    const auto it = links.interfaceDetails()->find(localIf_);
    if (it == links.interfaceDetails()->end()) {
      return false;
    }
    const auto& info = *it->second.info();
    const auto& addrs = *info.networks();
    const auto has = [&](const char* cidr) {
      const auto expected =
          folly::IPAddress::createNetwork(cidr, -1, /*mask=*/false);
      return std::ranges::any_of(addrs, [&](const auto& addr) {
        return expected == toIPNetwork(addr, /*applyMask=*/false);
      });
    };
    return *info.isUp() && addrs.size() == (v4 ? 2 : 1) && has(linkLocal) &&
        (!v4 || has(v4));
  }

  std::optional<thrift::SparkNeighbor>
  neighbor(const char* name) {
    std::vector<thrift::SparkNeighbor> neighbors;
    ctrl_->sync_getNeighbors(neighbors);
    const auto it = std::ranges::find_if(neighbors, [&](const auto& entry) {
      return *entry.nodeName() == name && *entry.localIfName() == localIf_ &&
          *entry.remoteIfName() == remoteIf_;
    });
    if (it == neighbors.end()) {
      return std::nullopt;
    }
    return *it;
  }

  bool
  established(const char* name, const char* v4, const char* v6) {
    const auto entry = neighbor(name);
    return entry && *entry->state() == "ESTABLISHED" &&
        toIPAddress(*entry->transportAddressV4()) == folly::IPAddress{v4} &&
        toIPAddress(*entry->transportAddressV6()) == folly::IPAddress{v6};
  }

  bool
  hasOriginatedIpv4Prefix() {
    const auto key = std::string{"prefix:B:["} + kV4Prefix + "]";
    thrift::Publication pub;
    ctrl_->sync_getKvStoreKeyValsArea(pub, {key}, "0");
    return pub.keyVals()->contains(key);
  }

 private:
  const char* localIf_;
  const char* remoteIf_;
  folly::EventBase evb_;
  std::unique_ptr<Ctrl> ctrl_;
};

template <typename Predicate>
bool
awaitSnapshot(Predicate ready) {
  const auto deadline = Clock::now() + kTimeout;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&evb]() noexcept { evb.terminateLoopSoon(); });
  while (!ready()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(20ms, remaining))) {
      throw std::runtime_error("Unable to schedule OpenrCtrl observation");
    }
    evb.loopForever();
  }
  return true;
}

const thrift::UnicastRoute*
findRoute(
    const std::vector<thrift::UnicastRoute>& routes,
    const folly::CIDRNetwork& prefix) {
  const auto it = std::ranges::find_if(routes, [&](const auto& route) {
    return toIPNetwork(*route.dest()) == prefix;
  });
  return it == routes.end() ? nullptr : &*it;
}

std::optional<Call>
nextCall(MultiNodeLab& lab, Clock::time_point deadline) {
  const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  return remaining > 0ms ? lab.awaitFibCall(Node::A, remaining) : std::nullopt;
}

void
expectNoTargetWrite(MultiNodeLab& lab) {
  const auto v4 = folly::IPAddress::createNetwork(kV4Prefix);
  const auto v6 = folly::IPAddress::createNetwork(kV6Prefix);
  const auto deadline = Clock::now() + kNoWriteWindow;
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_EQ(nullptr, findRoute(call->routes, v4)) << call->method;
    ASSERT_EQ(nullptr, findRoute(call->routes, v6)) << call->method;
  }
}

void
expectAcceptedAdds(MultiNodeLab& lab, const char* v4NextHop) {
  bool seenV4{false};
  bool seenV6{false};
  const auto v4 = folly::IPAddress::createNetwork(kV4Prefix);
  const auto v6 = folly::IPAddress::createNetwork(kV6Prefix);
  const auto deadline = Clock::now() + kTimeout;
  while (!seenV4 || !seenV6) {
    const auto call = nextCall(lab, deadline);
    ASSERT_TRUE(call) << "IPv4 observed: " << seenV4
                      << ", IPv6 observed: " << seenV6;
    for (bool isV4 : {true, false}) {
      const auto* route = findRoute(call->routes, isV4 ? v4 : v6);
      if (!route) {
        continue;
      }
      ASSERT_TRUE(call->accepted);
      ASSERT_EQ(kOpenrClient, call->clientId);
      ASSERT_TRUE(
          call->method == "syncFib" || call->method == "addUnicastRoutes");
      ASSERT_EQ(1, route->nextHops()->size());
      const auto& address = *route->nextHops()->front().address();
      EXPECT_EQ(kAIf, address.ifName().value_or(""));
      EXPECT_EQ(
          folly::IPAddress{isV4 ? v4NextHop : "fe80::b"}, toIPAddress(address));
      (isV4 ? seenV4 : seenV6) = true;
    }
  }
}

void
expectAcceptedDeletes(MultiNodeLab& lab) {
  bool seenV4{false};
  bool seenV6{false};
  const auto v4 = folly::IPAddress::createNetwork(kV4Prefix);
  const auto v6 = folly::IPAddress::createNetwork(kV6Prefix);
  const auto deadline = Clock::now() + kTimeout;
  while (!seenV4 || !seenV6) {
    const auto call = nextCall(lab, deadline);
    ASSERT_TRUE(call) << "IPv4 deleted: " << seenV4
                      << ", IPv6 deleted: " << seenV6;
    for (const auto& prefix : call->prefixes) {
      const auto network = toIPNetwork(prefix);
      if (network == v4 || network == v6) {
        ASSERT_TRUE(call->accepted);
        ASSERT_EQ(kOpenrClient, call->clientId);
        ASSERT_EQ("deleteUnicastRoutes", call->method);
        (network == v4 ? seenV4 : seenV6) = true;
      }
    }
  }
}

void
advertiseFromB(MultiNodeLab& lab) {
  lab.setPrefix(Node::B, kV4Prefix, /*advertised=*/true);
  lab.setPrefix(Node::B, kV6Prefix, /*advertised=*/true);
}

TEST(MultiNodeIpv4E2ETest, NativeV4RequiresMatchingSubnetAndRestoresRoutes) {
  MultiNodeLab lab{Mode::NATIVE_IPV4};
  TransitObserver atA{lab.controlPort(Node::A), kAIf, kBIf};
  TransitObserver atB{lab.controlPort(Node::B), kBIf, kAIf};
  lab.setTransitAddress(Node::B, kBAddress, /*isPresent=*/true);
  ASSERT_TRUE(awaitSnapshot([&] {
    return atA.hasAddresses("fe80::a/64") &&
        atB.hasAddresses("fe80::b/64", kBAddress);
  }));
  advertiseFromB(lab);
  ASSERT_TRUE(awaitSnapshot([&] { return atB.hasOriginatedIpv4Prefix(); }));
  EXPECT_FALSE(atA.neighbor("B"));
  ASSERT_NO_FATAL_FAILURE(expectNoTargetWrite(lab));

  lab.setTransitAddress(Node::A, kOtherSubnet, /*isPresent=*/true);
  ASSERT_TRUE(awaitSnapshot([&] {
    const auto neighbor = atA.neighbor("B");
    return neighbor && *neighbor->state() == "WARM" &&
        *neighbor->event() == "NEGOTIATION_FAILURE" &&
        toIPAddress(*neighbor->transportAddressV4()) ==
        folly::IPAddress{"192.0.2.1"};
  }));
  ASSERT_NO_FATAL_FAILURE(expectNoTargetWrite(lab));
  lab.setTransitAddress(Node::A, kOtherSubnet, /*isPresent=*/false);
  ASSERT_TRUE(awaitSnapshot(
      [&] { return atA.hasAddresses("fe80::a/64") && !atA.neighbor("B"); }));

  lab.setTransitAddress(Node::A, kAAddress, /*isPresent=*/true);
  ASSERT_TRUE(awaitSnapshot([&] {
    return atA.established("B", "192.0.2.1", "fe80::b") &&
        atB.established("A", "192.0.2.0", "fe80::a");
  }));
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdds(lab, "192.0.2.1"));

  lab.setTransitAddress(Node::A, kAAddress, /*isPresent=*/false);
  ASSERT_TRUE(awaitSnapshot(
      [&] { return atA.hasAddresses("fe80::a/64") && !atA.neighbor("B"); }));
  ASSERT_NO_FATAL_FAILURE(expectAcceptedDeletes(lab));
  ASSERT_NO_FATAL_FAILURE(expectNoTargetWrite(lab));

  lab.setTransitAddress(Node::A, kAAddress, /*isPresent=*/true);
  ASSERT_TRUE(awaitSnapshot(
      [&] { return atA.established("B", "192.0.2.1", "fe80::b"); }));
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdds(lab, "192.0.2.1"));
}

TEST(MultiNodeIpv4E2ETest, Ipv4OverIpv6InstallsBothFamiliesWithoutLocalIpv4) {
  MultiNodeLab lab{Mode::IPV4_OVER_IPV6};
  TransitObserver atA{lab.controlPort(Node::A), kAIf, kBIf};
  TransitObserver atB{lab.controlPort(Node::B), kBIf, kAIf};
  ASSERT_TRUE(awaitSnapshot([&] {
    return atA.hasAddresses("fe80::a/64") && atB.hasAddresses("fe80::b/64") &&
        atA.established("B", "0.0.0.0", "fe80::b") &&
        atB.established("A", "0.0.0.0", "fe80::a");
  }));

  advertiseFromB(lab);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdds(lab, "fe80::b"));
}

} // namespace
} // namespace openr::e2e
