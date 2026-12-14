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
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using FibCall = OpenrE2eLab::FibServiceCall;
using NextHop = std::pair<std::string, std::string>;
using NextHops = std::set<NextHop>;

constexpr auto kTimeout = 30s;
constexpr int kRpcTimeoutMs{5000};
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kArea[] = "0";
constexpr char kIngress[] = "eb01-l001";
constexpr char kEgress[] = "eb01-l003";
constexpr char kRemoteEb[] = "eb01.labbfb1";
constexpr char kControlEb[] = "eb-control";
constexpr char kControlIf[] = "po20001";
constexpr char kControlV4[] = "203.0.113.0/31";
constexpr char kControlV6[] = "fe80::61/64";
constexpr char kV4Loopback[] = "192.0.2.31/32";
constexpr char kV6Loopback[] = "2001:db8:400::1/128";

struct Uplink {
  const char* spine;
  const char* link;
  const char* dutIf;
  const char* dutAddress;
  const char* spineAddress;
  const char* nextHop;
};
constexpr Uplink kFirst{
    "eb01-s001",
    "leaf1-spine1",
    "po10001",
    "fe80::11/64",
    "fe80::12/64",
    "fe80::12"};
constexpr Uplink kSecond{
    "eb01-s002",
    "leaf1-spine2",
    "po10002",
    "fe80::21/64",
    "fe80::22/64",
    "fe80::22"};

folly::CIDRNetwork
hostAddress(const char* cidr) {
  return folly::IPAddress::createNetwork(cidr, -1, /*mask=*/false);
}

LinkOptions
fabricLink(const char* first, const char* second) {
  LinkOptions link;
  link.area = kArea;
  link.metric = 1;
  link.first.addresses = {hostAddress(first)};
  link.second.addresses = {hostAddress(second)};
  return link;
}

LinkOptions
uplink(const Uplink& spec) {
  auto link = fabricLink(spec.dutAddress, spec.spineAddress);
  link.name = spec.link;
  link.first.interfaceName = spec.dutIf;
  return link;
}

Topology
makeTopology() {
  NodeOptions ingress;
  ingress.areas = {kArea};
  ingress.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_v4() = true;
    config.v4_over_v6_nexthop() = true;
  };
  NodeOptions peer;
  peer.areas = {kArea};
  PrefixOptions prefix;
  prefix.area = kArea;
  auto ebLink = fabricLink("fe80::51/64", "fe80::52/64");
  ebLink.first.addresses.push_back(hostAddress("198.51.100.0/31"));
  ebLink.second.addresses.push_back(hostAddress("198.51.100.1/31"));
  auto controlLink = fabricLink(kControlV6, "fe80::62/64");
  controlLink.first.interfaceName = kControlIf;
  controlLink.first.addresses.push_back(hostAddress(kControlV4));
  controlLink.second.addresses.push_back(hostAddress("203.0.113.1/31"));

  return TopologyBuilder{"bbf-dual-family"}
      .realNode(kIngress, ingress)
      .syntheticNode(kFirst.spine, peer)
      .syntheticNode(kSecond.spine, peer)
      .syntheticNode(kEgress, peer)
      .syntheticNode(kRemoteEb, peer)
      .syntheticNode(kControlEb, peer)
      .link(kIngress, kControlEb, controlLink)
      .link(kIngress, kFirst.spine, uplink(kFirst))
      .link(kIngress, kSecond.spine, uplink(kSecond))
      .link(kFirst.spine, kEgress, fabricLink("fe80::31/64", "fe80::32/64"))
      .link(kSecond.spine, kEgress, fabricLink("fe80::41/64", "fe80::42/64"))
      .link(kEgress, kRemoteEb, ebLink)
      .prefix(kRemoteEb, kV4Loopback, prefix)
      .prefix(kRemoteEb, kV6Loopback, prefix)
      .build();
}

void
expectAddresses(
    const thrift::DumpLinksReply& links,
    const char* name,
    const std::set<folly::CIDRNetwork>& expected) {
  SCOPED_TRACE(name);
  const auto it = links.interfaceDetails()->find(name);
  ASSERT_NE(links.interfaceDetails()->end(), it);
  const auto& info = *it->second.info();
  EXPECT_TRUE(*info.isUp());
  ASSERT_EQ(expected.size(), info.networks()->size());
  std::set<folly::CIDRNetwork> actual;
  for (const auto& network : *info.networks()) {
    actual.insert(toIPNetwork(network, /*applyMask=*/false));
  }
  EXPECT_EQ(expected, actual);
}

void
expectFabricAndEbInterfaces(std::uint16_t port) {
  folly::EventBase evb;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  apache::thrift::Client<thrift::OpenrCtrlCpp> client{std::move(channel)};
  thrift::DumpLinksReply links;
  client.sync_getInterfaces(links);
  ASSERT_EQ(kIngress, *links.thisNodeName());
  expectAddresses(
      links, kControlIf, {hostAddress(kControlV4), hostAddress(kControlV6)});
  std::vector<thrift::SparkNeighbor> neighbors;
  client.sync_getNeighbors(neighbors);

  /*
   * The allocator fills IPv4 fields in the synthetic LSDB. The DUT-facing
   * addresses and Spark transport come from the interface and neighbor RPCs.
   */
  for (const auto* spec : {&kFirst, &kSecond}) {
    SCOPED_TRACE(spec->link);
    expectAddresses(links, spec->dutIf, {hostAddress(spec->dutAddress)});
    const auto neighbor =
        std::ranges::find_if(neighbors, [&](const auto& entry) {
          return *entry.nodeName() == spec->spine &&
              *entry.localIfName() == spec->dutIf;
        });
    ASSERT_NE(neighbors.end(), neighbor);
    EXPECT_EQ(kArea, *neighbor->area());
    EXPECT_EQ("ESTABLISHED", *neighbor->state());
    EXPECT_EQ(
        folly::IPAddress{spec->nextHop},
        toIPAddress(*neighbor->transportAddressV6()));
    EXPECT_EQ(
        folly::IPAddress{"0.0.0.0"},
        toIPAddress(*neighbor->transportAddressV4()));
  }
}

std::optional<FibCall>
nextCall(OpenrE2eLab& lab, Clock::time_point deadline) {
  const auto window =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  return window > 0ms ? lab.awaitFibServiceCall(window) : std::nullopt;
}

bool
mentions(const std::vector<std::string>& prefixes, std::string_view prefix) {
  return std::ranges::find(prefixes, prefix) != prefixes.end();
}

const thrift::UnicastRoute*
findRoute(const FibCall& call, const char* prefix) {
  const auto target = folly::IPAddress::createNetwork(prefix);
  const auto route = std::ranges::find_if(call.routes, [&](const auto& item) {
    return toIPNetwork(*item.dest()) == target;
  });
  return route == call.routes.end() ? nullptr : &*route;
}

NextHops
readNextHops(const thrift::UnicastRoute& route) {
  NextHops hops;
  for (const auto& hop : *route.nextHops()) {
    const auto& addr = *hop.address();
    const auto ip = toIPAddress(addr);
    EXPECT_TRUE(ip.isV6() && ip.isLinkLocal());
    hops.emplace(addr.ifName().value_or(""), ip.str());
  }
  EXPECT_EQ(hops.size(), route.nextHops()->size());
  return hops;
}

enum class Programming { STARTUP, LINK_CHANGE, IPV4_REANNOUNCE };

void
expectAcceptedRoutes(
    OpenrE2eLab& lab, const NextHops& expected, Programming phase) {
  bool gotV4 = false;
  bool gotV6 = phase == Programming::IPV4_REANNOUNCE;
  const auto deadline = Clock::now() + kTimeout;
  while (!gotV4 || !gotV6) {
    const auto call = nextCall(lab, deadline);
    ASSERT_TRUE(call) << "Accepted FibService route: IPv4=" << gotV4
                      << ", IPv6=" << gotV6;
    for (const auto* prefix : {kV4Loopback, kV6Loopback}) {
      if (!mentions(call->prefixes, prefix)) {
        continue;
      }
      SCOPED_TRACE(prefix);
      const bool isV4 = std::string_view{prefix} == kV4Loopback;
      ASSERT_TRUE(isV4 || phase != Programming::IPV4_REANNOUNCE)
          << "IPv6 changed when only the IPv4 loopback was reannounced";
      ASSERT_EQ(kFibClient, call->clientId);
      ASSERT_TRUE(call->accepted);
      ASSERT_TRUE(mentions(call->acceptedPrefixes, prefix));
      if (phase == Programming::STARTUP) {
        ASSERT_TRUE(
            call->method == "syncFib" || call->method == "addUnicastRoutes");
      } else {
        ASSERT_EQ("addUnicastRoutes", call->method);
      }
      const auto* route = findRoute(*call, prefix);
      ASSERT_NE(nullptr, route);
      const auto actual = readNextHops(*route);
      if (phase == Programming::STARTUP) {
        ASSERT_FALSE(actual.empty());
        ASSERT_TRUE(std::ranges::includes(expected, actual));
      } else {
        ASSERT_EQ(expected, actual);
      }
      (isV4 ? gotV4 : gotV6) = actual == expected;
    }
  }
}

void
expectIpv4Delete(OpenrE2eLab& lab) {
  const auto deadline = Clock::now() + kTimeout;
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_FALSE(mentions(call->prefixes, kV6Loopback));
    if (!mentions(call->prefixes, kV4Loopback)) {
      continue;
    }
    EXPECT_EQ("deleteUnicastRoutes", call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    EXPECT_EQ(std::vector<std::string>{kV4Loopback}, call->acceptedPrefixes);
    return;
  }
  FAIL() << "FibService did not accept the IPv4 withdrawal";
}

class BbfDualFamilyE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.startFibServiceObservation();
    lab_.start();
    // The lab installs each DUT port's IPv6 address at startup.
    lab_.setInterfaceAddress(kControlEb, kControlV4, /*isPresent=*/true);
    ASSERT_TRUE(lab_.awaitAdjacency(kFirst.spine, /*isUp=*/true, kTimeout));
    ASSERT_TRUE(lab_.awaitAdjacency(kSecond.spine, /*isUp=*/true, kTimeout));
    ASSERT_TRUE(lab_.awaitAdjacency(kControlEb, /*isUp=*/true, kTimeout));
    ASSERT_NO_FATAL_FAILURE(
        expectAcceptedRoutes(lab_, ecmp_, Programming::STARTUP));
    ASSERT_NO_FATAL_FAILURE(expectInstalled({kFirst.spine, kSecond.spine}));
    ASSERT_NO_FATAL_FAILURE(expectFabricAndEbInterfaces(lab_.controlPort()));
  }

  void
  expectInstalled(const std::vector<std::string>& spines) {
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kV4Loopback, spines, kTimeout));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kV6Loopback, spines, kTimeout));
  }

  const NextHops ecmp_{
      {kFirst.dutIf, kFirst.nextHop}, {kSecond.dutIf, kSecond.nextHop}};
  OpenrE2eLab lab_{makeTopology()};
};

// BBF WS1 HLD §2.2.2.1 and §2.2.2.5; area 0 configuration: T291891600.
TEST_F(BbfDualFamilyE2ETest, Ipv4OverIpv6SurvivesUplinkLossAndRestoresEcmp) {
  lab_.startFibServiceObservation();
  lab_.setLinkState(kFirst.link, /*isUp=*/false);
  ASSERT_TRUE(lab_.awaitAdjacency(kFirst.spine, /*isUp=*/false, kTimeout));
  ASSERT_TRUE(lab_.awaitAdjacency(kSecond.spine, /*isUp=*/true, kTimeout));
  const NextHops survivor{{kSecond.dutIf, kSecond.nextHop}};
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedRoutes(lab_, survivor, Programming::LINK_CHANGE));
  ASSERT_NO_FATAL_FAILURE(expectInstalled({kSecond.spine}));

  lab_.startFibServiceObservation();
  lab_.setLinkState(kFirst.link, /*isUp=*/true);
  ASSERT_TRUE(lab_.awaitAdjacency(kFirst.spine, /*isUp=*/true, kTimeout));
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedRoutes(lab_, ecmp_, Programming::LINK_CHANGE));
  ASSERT_NO_FATAL_FAILURE(expectInstalled({kFirst.spine, kSecond.spine}));
}

TEST_F(BbfDualFamilyE2ETest, RemoteIpv4WithdrawAndReannouncePreserveIpv6) {
  lab_.startFibServiceObservation();
  lab_.withdrawPrefix(kRemoteEb, kV4Loopback);
  ASSERT_NO_FATAL_FAILURE(expectIpv4Delete(lab_));
  ASSERT_TRUE(lab_.awaitRouteAbsent(kV4Loopback, 0ms));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(
      kV6Loopback, {kFirst.spine, kSecond.spine}, 0ms));

  lab_.advertisePrefix(kRemoteEb, kV4Loopback);
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedRoutes(lab_, ecmp_, Programming::IPV4_REANNOUNCE));
  ASSERT_NO_FATAL_FAILURE(expectInstalled({kFirst.spine, kSecond.spine}));
}

} // namespace
} // namespace openr::e2e
