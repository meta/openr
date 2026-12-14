/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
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
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using FibCall = OpenrE2eLab::FibServiceCall;
using Adjacencies = std::vector<thrift::AdjacencyDatabase>;

constexpr auto kTimeout = 25s;
constexpr int kRpcTimeoutMs{5000};
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kArea[] = "0";
constexpr char kIngress[] = "eb01-l001";
constexpr char kEgress[] = "eb01-l003";
constexpr char kSpine[] = "eb01-s001";
constexpr char kEb[] = "eb01.phx1";
constexpr char kTarget[] = "2001:db8:18::1/128";
constexpr char kControl[] = "2001:db8:20::1/128";
constexpr char kInternalDownlink[] = "spine-egress";
constexpr char kExternalDownlink[] = "eb-egress";
constexpr std::int32_t kInternalBase{1};
constexpr std::int32_t kInternalCap{9};
constexpr std::int32_t kExternalBase{10};
constexpr std::int32_t kRequestedIncrement{50};

struct FirstLeg {
  const char* peer;
  const char* interface;
  const char* dutAddress;
  const char* peerAddress;
};
constexpr FirstLeg kInternal{kSpine, "po10001", "fe80::11", "fe80::12"};
constexpr FirstLeg kExternal{kEb, "po20001", "fe80::21", "fe80::22"};

LinkOptions
link(const char* name, std::int32_t metric) {
  LinkOptions options;
  options.name = name;
  options.area = kArea;
  options.metric = metric;
  return options;
}

LinkOptions
firstLeg(const char* name, const FirstLeg& leg, std::int32_t metric) {
  auto options = link(name, metric);
  options.first.interfaceName = leg.interface;
  options.first.addresses = {folly::IPAddress::createNetwork(
      std::string{leg.dutAddress} + "/64", -1, /*mask=*/false)};
  options.second.addresses = {folly::IPAddress::createNetwork(
      std::string{leg.peerAddress} + "/64", -1, /*mask=*/false)};
  return options;
}

Topology
makeTopology() {
  NodeOptions ingress;
  ingress.areas = {kArea};
  ingress.customizeConfig = [](thrift::OpenrConfig& config) {
    thrift::InterfaceMetricStatic internal;
    internal.interface_regexes() = {"^po10001$"};
    internal.metric() = kInternalBase;
    internal.max_metric() = kInternalCap;
    thrift::InterfaceMetricStatic external;
    external.interface_regexes() = {"^po20001$"};
    external.metric() = kExternalBase;
    config.link_monitor_config()->static_interface_metrics() = {
        std::move(internal), std::move(external)};
  };
  PrefixOptions prefix;
  prefix.area = kArea;
  /*
   * This area-0 fixture models the physical graph after BBF alias resolution.
   * The EB attaches to a data leaf at each end. The case starts with both
   * reciprocal paths and the egress leaf's loopback in the LSDB.
   */
  return TopologyBuilder{"bbf-drain-cost"}
      .realNode(kIngress, ingress)
      .syntheticNode(kSpine)
      .syntheticNode(kEb)
      .syntheticNode(kEgress)
      .link(
          kIngress, kSpine, firstLeg("ingress-spine", kInternal, kInternalBase))
      .link(kIngress, kEb, firstLeg("ingress-eb", kExternal, kExternalBase))
      .link(kSpine, kEgress, link(kInternalDownlink, kInternalBase))
      .link(kEb, kEgress, link(kExternalDownlink, kExternalBase))
      .prefix(kEgress, kTarget, prefix)
      .prefix(kEb, kControl, prefix)
      .build();
}

CtrlClient
connect(folly::EventBase& evb, std::uint16_t port) {
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return CtrlClient{std::move(channel)};
}

const thrift::Adjacency*
findEdge(const Adjacencies& dbs, const char* from, const char* to) {
  const auto db = std::ranges::find_if(
      dbs, [&](const auto& item) { return *item.thisNodeName() == from; });
  if (db == dbs.end()) {
    return nullptr;
  }
  const auto edge =
      std::ranges::find_if(*db->adjacencies(), [&](const auto& item) {
        return *item.otherNodeName() == to;
      });
  return edge == db->adjacencies()->end() ? nullptr : &*edge;
}

void
expectEdge(
    const Adjacencies& dbs,
    const char* from,
    const char* to,
    std::optional<std::int32_t> metric,
    std::int32_t increment = 0) {
  SCOPED_TRACE(testing::Message() << from << " -> " << to);
  const auto* edge = findEdge(dbs, from, to);
  if (!metric) {
    EXPECT_EQ(nullptr, edge);
    return;
  }
  ASSERT_NE(nullptr, edge);
  EXPECT_EQ(*metric, *edge->metric());
  EXPECT_EQ(increment, *edge->linkMetricIncrementVal());
  EXPECT_FALSE(*edge->isOverloaded());
}

void
expectPublishedMetrics(
    CtrlClient& ctrl,
    std::int32_t localMetric,
    std::int32_t localIncrement,
    std::optional<std::int32_t> spineMetric) {
  thrift::AdjacenciesFilter filter;
  filter.selectAreas() = {kArea};
  std::map<std::string, Adjacencies> areas;
  ctrl.sync_getDecisionAreaAdjacenciesFiltered(areas, filter);
  ASSERT_TRUE(areas.contains(kArea));
  const auto& dbs = areas.at(kArea);
  expectEdge(dbs, kIngress, kSpine, localMetric, localIncrement);
  expectEdge(dbs, kSpine, kIngress, kInternalBase);
  expectEdge(dbs, kSpine, kEgress, spineMetric);
  expectEdge(
      dbs,
      kEgress,
      kSpine,
      spineMetric ? std::optional{kInternalBase} : std::nullopt);
  expectEdge(dbs, kIngress, kEb, kExternalBase);
  expectEdge(dbs, kEb, kIngress, kExternalBase);
  expectEdge(dbs, kEb, kEgress, kExternalBase);
  expectEdge(dbs, kEgress, kEb, kExternalBase);
}

bool
mentions(const std::vector<std::string>& prefixes, std::string_view prefix) {
  return std::ranges::find(prefixes, prefix) != prefixes.end();
}

const thrift::UnicastRoute*
findTarget(const FibCall& call) {
  const auto prefix = folly::IPAddress::createNetwork(kTarget);
  const auto route = std::ranges::find_if(call.routes, [&](const auto& item) {
    return toIPNetwork(*item.dest()) == prefix;
  });
  return route == call.routes.end() ? nullptr : &*route;
}

void
expectNextHop(
    const thrift::UnicastRoute& route,
    const FirstLeg& leg,
    std::int32_t metric) {
  ASSERT_EQ(1, route.nextHops()->size());
  const auto& hop = route.nextHops()->front();
  EXPECT_EQ(leg.interface, hop.address()->ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{leg.peerAddress}, toIPAddress(*hop.address()));
  EXPECT_EQ(kArea, hop.area().value_or(""));
  EXPECT_EQ(leg.peer, hop.neighborNodeName().value_or(""));
  EXPECT_EQ(metric, *hop.metric());
  ASSERT_TRUE(hop.cost().has_value());
  EXPECT_EQ(metric, *hop.cost());
}

void
expectAcceptedTarget(
    OpenrE2eLab& lab,
    const FirstLeg& leg,
    std::int32_t metric,
    bool startup = false) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
    const auto call = lab.awaitFibServiceCall(remaining);
    ASSERT_TRUE(call) << "Missing FibService update for " << kTarget;
    if (!startup) {
      EXPECT_FALSE(mentions(call->prefixes, kControl));
    }
    if (!mentions(call->prefixes, kTarget)) {
      continue;
    }
    SCOPED_TRACE(call->method);
    ASSERT_EQ(kFibClient, call->clientId);
    ASSERT_TRUE(call->accepted);
    ASSERT_TRUE(mentions(call->acceptedPrefixes, kTarget));
    ASSERT_TRUE(
        call->method == "addUnicastRoutes" ||
        (startup && call->method == "syncFib"));
    const auto* route = findTarget(*call);
    ASSERT_NE(nullptr, route);
    expectNextHop(*route, leg, metric);
    return;
  }
  FAIL() << "FibService did not accept " << kTarget << " before the deadline";
}

void
expectInstalled(OpenrE2eLab& lab, const FirstLeg& target) {
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {target.peer}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kEb}, 0ms));
}

// BBF WS1 HLD §2.2.2.6: 18 through the drained fabric is less than 20 via EB.
TEST(BbfDrainCostE2ETest, CappedInternalPathWinsUntilItLosesReciprocity) {
  OpenrE2eLab lab{makeTopology()};
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kSpine, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kEb, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kEb}, kTimeout));
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedTarget(lab, kInternal, 2, /*startup=*/true));
  ASSERT_NO_FATAL_FAILURE(expectInstalled(lab, kInternal));

  folly::EventBase evb;
  auto ctrl = connect(evb, lab.controlPort());
  ASSERT_NO_FATAL_FAILURE(expectPublishedMetrics(ctrl, 1, 0, 1));
  lab.startFibServiceObservation();

  ctrl.sync_setInterfaceMetricIncrement(
      kInternal.interface, kRequestedIncrement);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedTarget(lab, kInternal, 10));
  ASSERT_NO_FATAL_FAILURE(
      expectPublishedMetrics(ctrl, 9, kRequestedIncrement, 1));
  ASSERT_NO_FATAL_FAILURE(expectInstalled(lab, kInternal));

  lab.setLinkMetric(kInternalDownlink, kSpine, kInternalCap);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedTarget(lab, kInternal, 18));
  ASSERT_NO_FATAL_FAILURE(
      expectPublishedMetrics(ctrl, 9, kRequestedIncrement, 9));
  ASSERT_NO_FATAL_FAILURE(expectInstalled(lab, kInternal));

  lab.setLinkState(kInternalDownlink, /*isUp=*/false);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedTarget(lab, kExternal, 20));
  ASSERT_NO_FATAL_FAILURE(
      expectPublishedMetrics(ctrl, 9, kRequestedIncrement, std::nullopt));
  ASSERT_NO_FATAL_FAILURE(expectInstalled(lab, kExternal));

  lab.setLinkState(kInternalDownlink, /*isUp=*/true);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedTarget(lab, kInternal, 18));
  ASSERT_NO_FATAL_FAILURE(
      expectPublishedMetrics(ctrl, 9, kRequestedIncrement, 9));
  ASSERT_NO_FATAL_FAILURE(expectInstalled(lab, kInternal));

  lab.setLinkMetric(kInternalDownlink, kSpine, kInternalBase);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedTarget(lab, kInternal, 10));
  ASSERT_NO_FATAL_FAILURE(
      expectPublishedMetrics(ctrl, 9, kRequestedIncrement, 1));
  ctrl.sync_unsetInterfaceMetricIncrement(kInternal.interface);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedTarget(lab, kInternal, 2));
  ASSERT_NO_FATAL_FAILURE(expectPublishedMetrics(ctrl, 1, 0, 1));
  ASSERT_NO_FATAL_FAILURE(expectInstalled(lab, kInternal));
}

} // namespace
} // namespace openr::e2e
