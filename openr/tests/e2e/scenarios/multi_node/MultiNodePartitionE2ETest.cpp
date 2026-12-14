/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/MultiNodeLab.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Node = MultiNodeLab::Node;
using Call = MockNetlinkFibHandler::UnicastCall;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 20s;
constexpr auto kIsolatedObservation = 500ms;
constexpr auto kOpenrClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kArea[] = "0";
constexpr char kFromS[] = "2001:db8:51::/64";
constexpr char kFromA[] = "2001:db8:a1::/64";
constexpr char kFromB[] = "2001:db8:b1::/64";

KvClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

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
      throw std::runtime_error("Could not schedule KvStore observation");
    }
    evb.loopForever();
  }
  return true;
}

bool
peerIs(KvClient& client, const char* node, bool connected) {
  thrift::PeersMap peers;
  client.sync_getKvStorePeersArea(peers, kArea);
  const auto peer = peers.find(node);
  if (!connected) {
    return peer == peers.end();
  }
  return peer != peers.end() &&
      *peer->second.state() == thrift::KvStorePeerState::INITIALIZED;
}

std::string
prefixKey(const char* origin, const char* cidr) {
  return PrefixKey(origin, folly::IPAddress::createNetwork(cidr), kArea)
      .getPrefixKeyV2();
}

std::optional<thrift::Value>
readKey(KvClient& client, const std::string& key) {
  thrift::Publication publication;
  client.sync_getKvStoreKeyValsArea(publication, {key}, kArea);
  const auto value = publication.keyVals()->find(key);
  if (value == publication.keyVals()->end()) {
    return std::nullopt;
  }
  return value->second;
}

bool
samePrefixValue(
    const std::optional<thrift::Value>& observed,
    const thrift::Value& expected) {
  return observed && observed->value().has_value() &&
      *observed->version() == *expected.version() &&
      *observed->originatorId() == *expected.originatorId() &&
      *observed->value() == *expected.value();
}

bool
hasWithdrawal(const Call& call, const folly::CIDRNetwork& prefix) {
  return std::ranges::any_of(call.prefixes, [&](const auto& value) {
    return toIPNetwork(value) == prefix;
  });
}

const thrift::UnicastRoute*
findRoute(const Call& call, const folly::CIDRNetwork& prefix) {
  const auto route = std::ranges::find_if(call.routes, [&](const auto& value) {
    return toIPNetwork(*value.dest()) == prefix;
  });
  return route == call.routes.end() ? nullptr : &*route;
}

std::optional<Call>
awaitRouteCall(MultiNodeLab& lab, Node observer, std::string_view method) {
  const auto deadline = Clock::now() + kTimeout;
  const auto prefix = folly::IPAddress::createNetwork(kFromS);
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    auto call = lab.awaitFibCall(
        observer, std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (call && call->method == method &&
        (hasWithdrawal(*call, prefix) || findRoute(*call, prefix))) {
      return call;
    }
  }
  return std::nullopt;
}

void
expectNextHop(const Call& call, const char* interface, const char* address) {
  const auto* route = findRoute(call, folly::IPAddress::createNetwork(kFromS));
  ASSERT_NE(nullptr, route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& nextHop = *route->nextHops()->front().address();
  EXPECT_EQ(interface, nextHop.ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{address}, toIPAddress(nextHop));
}

void
expectRouteRetainedAtB(MultiNodeLab& lab) {
  const auto prefix = folly::IPAddress::createNetwork(kFromS);
  while (const auto call = lab.awaitFibCall(Node::B, 0ms)) {
    ASSERT_TRUE(call->accepted && call->clientId == kOpenrClient);
    EXPECT_FALSE(hasWithdrawal(*call, prefix));
    if (call->method == "syncFib" || findRoute(*call, prefix)) {
      ASSERT_NO_FATAL_FAILURE(expectNextHop(*call, "b-s", "fe80::d"));
    }
  }
}

TEST(MultiNodePartitionE2ETest, ResyncsPrefixOriginatedBehindTransitPartition) {
  MultiNodeLab lab;
  folly::EventBase evb;
  auto a = connect(evb, lab.kvStorePort(Node::A));
  auto b = connect(evb, lab.kvStorePort(Node::B));
  auto s = connect(evb, lab.kvStorePort(Node::S));
  for (const auto node : {Node::A, Node::B}) {
    SCOPED_TRACE(node == Node::A ? "A startup" : "B startup");
    const auto sync = lab.awaitFibCall(node, kTimeout);
    ASSERT_TRUE(sync && sync->accepted && sync->clientId == kOpenrClient);
    ASSERT_EQ("syncFib", sync->method);
  }
  ASSERT_TRUE(awaitSnapshot([&] {
    return peerIs(a, "B", /*connected=*/true) &&
        peerIs(b, "A", /*connected=*/true) &&
        peerIs(b, "S", /*connected=*/true);
  })) << "Initial KvStore peers";
  lab.setPrefix(Node::S, kFromS, /*advertised=*/true);
  const auto baselineB = awaitRouteCall(lab, Node::B, "addUnicastRoutes");
  const auto baselineA = awaitRouteCall(lab, Node::A, "addUnicastRoutes");
  ASSERT_TRUE(
      baselineB && baselineB->accepted && baselineB->clientId == kOpenrClient);
  ASSERT_TRUE(
      baselineA && baselineA->accepted && baselineA->clientId == kOpenrClient);
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*baselineB, "b-s", "fe80::d"));
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*baselineA, "a-b", "fe80::b"));

  lab.setTransitLink(/*isUp=*/false);
  const auto removal = awaitRouteCall(lab, Node::A, "deleteUnicastRoutes");
  ASSERT_TRUE(removal && removal->accepted && removal->clientId == kOpenrClient)
      << "A must withdraw S's route after the cut";
  ASSERT_TRUE(awaitSnapshot([&] {
    return peerIs(a, "B", /*connected=*/false) &&
        peerIs(b, "A", /*connected=*/false) &&
        peerIs(b, "S", /*connected=*/true);
  })) << "Only the A-B KvStore peering must go down";

  const auto isolatedKey = prefixKey("A", kFromA);
  ASSERT_FALSE(readKey(a, isolatedKey));
  lab.setPrefix(Node::A, kFromA, /*advertised=*/true);
  std::optional<thrift::Value> isolatedValue;
  ASSERT_TRUE(awaitSnapshot([&] {
    isolatedValue = readKey(a, isolatedKey);
    return isolatedValue && isolatedValue->value().has_value();
  })) << "A must originate its prefix before the link returns";
  ASSERT_EQ("A", *isolatedValue->originatorId());

  const auto controlKey = prefixKey("B", kFromB);
  ASSERT_FALSE(readKey(s, controlKey));
  lab.setPrefix(Node::B, kFromB, /*advertised=*/true);
  ASSERT_TRUE(awaitSnapshot([&] {
    const auto control = readKey(s, controlKey);
    return control && control->value().has_value() &&
        *control->originatorId() == "B";
  })) << "B must still deliver fresh routes to S during the cut";
  ASSERT_FALSE(
      lab.awaitAPrefixAtS(kFromA, /*advertised=*/true, kIsolatedObservation));
  ASSERT_FALSE(readKey(b, isolatedKey));
  ASSERT_FALSE(readKey(s, isolatedKey));
  ASSERT_NO_FATAL_FAILURE(expectRouteRetainedAtB(lab));

  lab.setTransitLink(/*isUp=*/true);
  ASSERT_TRUE(awaitSnapshot([&] {
    return peerIs(a, "B", /*connected=*/true) &&
        peerIs(b, "A", /*connected=*/true);
  })) << "A and B must resynchronize";
  const auto recovery = awaitRouteCall(lab, Node::A, "addUnicastRoutes");
  ASSERT_TRUE(
      recovery && recovery->accepted && recovery->clientId == kOpenrClient);
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*recovery, "a-b", "fe80::b"));
  ASSERT_TRUE(awaitSnapshot([&] {
    return samePrefixValue(readKey(b, isolatedKey), *isolatedValue) &&
        samePrefixValue(readKey(s, isolatedKey), *isolatedValue);
  })) << "B and S must learn A's unchanged publication without another announce";
  EXPECT_TRUE(lab.awaitAPrefixAtS(kFromA, /*advertised=*/true, 0ms));
}

} // namespace
} // namespace openr::e2e
