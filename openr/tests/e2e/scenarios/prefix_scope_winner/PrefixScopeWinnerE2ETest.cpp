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
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <configerator/structs/neteng/config/gen-cpp2/routing_policy_types.h>
#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

namespace policy = neteng::config::routing_policy;
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = 20s;
constexpr auto kRpcTimeout = 5000ms;
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kSource[] = "origin";
constexpr char kTarget[] = "target-observer";
constexpr char kControl[] = "control-observer";
constexpr char kAreaA[] = "A";
constexpr char kAreaB[] = "B";
constexpr char kAreaC[] = "C";
constexpr char kSourceIf[] = "pfx-source";
constexpr char kNextHop[] = "fe80::a2";
constexpr char kPolicyName[] = "permit-interface-tag";
constexpr char kPermitTag[] = "INTERFACE_SUBNET";
constexpr char kPeerTag[] = "peer-winner";
constexpr char kAddress[] = "2001:db8:90::abcd/64";
constexpr char kPrefix[] = "2001:db8:90::/64";
constexpr char kMarker[] = "2001:db8:91::/64";
constexpr int kLocalPathPreference = 1000;
constexpr int kLocalSourcePreference = 200;
constexpr int kRemotePathPreference = 2000;
constexpr int kRemoteSourcePreference = 300;
constexpr int kRemoteDistance = 4;

policy::PolicyConfig
makePolicy() {
  policy::OpenrTag permit;
  permit.tagSet() = {kPermitTag};
  policy::OpenrTags tags;
  tags.objects()->emplace("allowed", std::move(permit));
  policy::FilterCriteria criterion;
  criterion.openrTags() = {"allowed"};
  criterion.condition() = "matchAny";
  criterion.condition_id() = policy::RuleCondition::matchAny;
  criterion.operation() = "subset";
  criterion.operation_id() = policy::Operator::subset;
  policy::FilterRule rule;
  rule._name() = "allow-marked";
  rule.condition() = "matchAll";
  rule.condition_id() = policy::RuleCondition::matchAll;
  rule.criteria() = {std::move(criterion)};
  rule.ruleMatchAction() = "allow";
  rule.ruleMatchAction_id() = policy::RuleAction::allow;
  rule.ruleMissAction() = "deny";
  rule.ruleMissAction_id() = policy::RuleAction::deny;
  policy::Filter filter;
  filter.ruleset() = {std::move(rule)};
  filter.rulesetMissAction() = "deny";
  filter.rulesetMissAction_id() = policy::RuleAction::deny;
  policy::Filters filters;
  filters.objects()->emplace(kPolicyName, std::move(filter));
  policy::PolicyConfig config;
  config.definitions()->openrTag() = std::move(tags);
  config.filters()->routePropagationPolicy() = std::move(filters);
  return config;
}

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kAreaA, kAreaB, kAreaC};
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_best_route_selection() = true;
    config.area_policies() = makePolicy();
    for (auto& area : *config.areas()) {
      if (*area.area_id() != kAreaA) {
        area.redistribute_interface_regexes() = {"^pfx-source$"};
      }
      if (*area.area_id() == kAreaB) {
        area.import_policy_name() = kPolicyName;
      }
    }
  };
  TopologyBuilder topology{"prefix-scope-winner"};
  topology.realNode(kDut, dut);
  for (const auto& [peer, area] :
       {std::pair{kSource, kAreaA},
        std::pair{kTarget, kAreaB},
        std::pair{kControl, kAreaC}}) {
    NodeOptions node;
    node.areas = {area};
    LinkOptions link;
    link.area = area;
    if (std::string_view{peer} == kSource) {
      link.first.interfaceName = kSourceIf;
      link.first.addresses = {
          folly::IPAddress::createNetwork("fe80::a1/64", -1, /*mask=*/false)};
      link.second.addresses = {
          folly::IPAddress::createNetwork("fe80::a2/64", -1, /*mask=*/false)};
    }
    topology.syntheticNode(peer, node).link(kDut, peer, link);
  }
  return topology.build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto socket =
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeout.count());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeout.count());
  return channel;
}

std::uint16_t
peerPort(CtrlClient& ctrl, const char* peer, const char* area) {
  thrift::PeersMap peers;
  ctrl.sync_getKvStorePeersArea(peers, area);
  return static_cast<std::uint16_t>(*peers.at(peer).ctrlPort());
}

thrift::PrefixEntry
localEntry() {
  thrift::PrefixEntry result;
  result.prefix() = toIpPrefix(kPrefix);
  result.type() = thrift::PrefixType::LOOPBACK;
  result.tags() = {kPermitTag, "dut:pfx-source"};
  result.metrics()->path_preference() = kLocalPathPreference;
  result.metrics()->source_preference() = kLocalSourcePreference;
  return result;
}

PrefixOptions
remoteOptions(const char* tag) {
  PrefixOptions options;
  options.area = kAreaA;
  options.tags = {tag};
  auto& metrics = options.attributes.metrics.emplace();
  metrics.path_preference() = kRemotePathPreference;
  metrics.source_preference() = kRemoteSourcePreference;
  metrics.distance() = kRemoteDistance;
  return options;
}

thrift::PrefixEntry
ribEntry(const char* prefix, const char* tag) {
  thrift::PrefixEntry result;
  result.prefix() = toIpPrefix(prefix);
  result.type() = thrift::PrefixType::RIB;
  result.tags() = {tag};
  result.area_stack() = {kAreaA};
  result.metrics()->path_preference() = kRemotePathPreference;
  result.metrics()->source_preference() = kRemoteSourcePreference;
  result.metrics()->distance() = kRemoteDistance + 1;
  return result;
}

class PeerReceiver final {
 public:
  PeerReceiver(const char* name, const char* area, CtrlClient& ctrl)
      : name_{name},
        area_{area},
        client_{connect(evb_, peerPort(ctrl, name, area))} {}

  std::int64_t
  expectNewer(
      const thrift::PrefixEntry& entry,
      std::int64_t previous,
      bool tombstone = false) {
    SCOPED_TRACE(name_);
    const auto deadline = Clock::now() + kTimeout;
    for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      const auto value =
          read(*entry.prefix(), std::min(remaining, kRpcTimeout));
      if (value && *value->version() > previous) {
        expectPayload(*value, entry, tombstone);
        return *value->version();
      }
    }
    throw std::runtime_error(
        std::string{name_} + " did not receive a newer key");
  }

  void
  expectCurrent(
      const thrift::PrefixEntry& entry, std::int64_t version, bool tombstone) {
    SCOPED_TRACE(name_);
    const auto value = read(*entry.prefix(), kRpcTimeout);
    ASSERT_TRUE(value);
    EXPECT_EQ(version, *value->version());
    expectPayload(*value, entry, tombstone);
  }

 private:
  std::optional<thrift::Value>
  read(const thrift::IpPrefix& prefix, std::chrono::milliseconds timeout) {
    const auto key =
        PrefixKey(kDut, toIPNetwork(prefix), area_).getPrefixKeyV2();
    apache::thrift::RpcOptions options;
    options.setTimeout(timeout);
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(options, publication, {key}, area_);
    EXPECT_EQ(area_, *publication.area());
    const auto found = publication.keyVals()->find(key);
    return found == publication.keyVals()->end()
        ? std::nullopt
        : std::optional<thrift::Value>{found->second};
  }

  static void
  expectPayload(
      const thrift::Value& value,
      const thrift::PrefixEntry& entry,
      bool tombstone) {
    EXPECT_EQ(kDut, *value.originatorId());
    ASSERT_TRUE(value.value().has_value());
    const auto db =
        apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
            *value.value());
    EXPECT_EQ(kDut, *db.thisNodeName());
    EXPECT_EQ(tombstone, *db.deletePrefix());
    thrift::PrefixEntry deleted;
    deleted.prefix() = *entry.prefix();
    EXPECT_EQ(std::vector{tombstone ? deleted : entry}, *db.prefixEntries());
  }

  const char* name_;
  const char* area_;
  folly::EventBase evb_;
  KvClient client_;
};

void
expectAcceptedViaSource(
    const FibCall& call, const thrift::UnicastRoute& route) {
  EXPECT_EQ(kFibClient, call.clientId);
  EXPECT_EQ("addUnicastRoutes", call.method);
  EXPECT_TRUE(call.accepted);
  const auto cidr =
      folly::IPAddress::networkToString(toIPNetwork(*route.dest()));
  EXPECT_NE(
      call.acceptedPrefixes.end(),
      std::ranges::find(call.acceptedPrefixes, cidr));
  ASSERT_EQ(1, route.nextHops()->size());
  const auto& hop = route.nextHops()->front();
  EXPECT_EQ(kSourceIf, hop.address()->ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{kNextHop}, toIPAddress(*hop.address()));
  EXPECT_EQ(kAreaA, hop.area().value_or(""));
  EXPECT_EQ(kSource, hop.neighborNodeName().value_or(""));
}

void
expectFibThroughMarker(OpenrE2eLab& lab) {
  const auto deadline = Clock::now() + kTimeout;
  const auto target = toIpPrefix(kPrefix);
  const auto marker = toIpPrefix(kMarker);
  bool sawTarget = false;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(call) << "FibService did not receive the marker";
    ASSERT_NE("syncFib", call->method);
    if (call->method == "deleteUnicastRoutes") {
      EXPECT_EQ(
          call->prefixes.end(), std::ranges::find(call->prefixes, kPrefix));
    }
    bool sawMarker = false;
    for (const auto& route : call->routes) {
      if (*route.dest() == target || *route.dest() == marker) {
        ASSERT_NO_FATAL_FAILURE(expectAcceptedViaSource(*call, route));
        sawTarget |= *route.dest() == target;
        sawMarker |= *route.dest() == marker;
      }
    }
    if (sawMarker) {
      EXPECT_TRUE(sawTarget);
      return;
    }
  }
  FAIL() << "FibService did not receive the marker";
}

TEST(
    PrefixScopeWinnerE2ETest, DeniedGlobalRibWinnerDoesNotExposeLocalFallback) {
  OpenrE2eLab lab{makeTopology()};
  lab.startFibServiceObservation();
  lab.start();
  const auto initial = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(initial);
  ASSERT_EQ("syncFib", initial->method);
  ASSERT_TRUE(initial->accepted);
  for (const auto* peer : {kSource, kTarget, kControl}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kTimeout));
  }
  lab.setInterfaceAddress(kSource, kAddress, /*isPresent=*/true);
  folly::EventBase evb;
  CtrlClient ctrl{connect(evb, lab.controlPort())};
  PeerReceiver target{kTarget, kAreaB, ctrl};
  PeerReceiver control{kControl, kAreaC, ctrl};
  const auto local = localEntry();
  const auto targetLocal = target.expectNewer(local, 0);
  const auto controlLocal = control.expectNewer(local, 0);
  ASSERT_TRUE(lab.awaitRouteAbsent(kPrefix, 0ms));

  lab.advertisePrefix(kSource, kPrefix, remoteOptions(kPeerTag));
  const auto targetTombstone =
      target.expectNewer(local, targetLocal, /*tombstone=*/true);
  const auto remote = ribEntry(kPrefix, kPeerTag);
  const auto controlRib = control.expectNewer(remote, controlLocal);

  lab.advertisePrefix(kSource, kMarker, remoteOptions(kPermitTag));
  target.expectNewer(ribEntry(kMarker, kPermitTag), 0);
  control.expectNewer(ribEntry(kMarker, kPermitTag), 0);
  target.expectCurrent(local, targetTombstone, /*tombstone=*/true);
  control.expectCurrent(remote, controlRib, /*tombstone=*/false);
  ASSERT_NO_FATAL_FAILURE(expectFibThroughMarker(lab));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kPrefix, {kSource}, 0ms));

  lab.withdrawPrefix(kSource, kPrefix, remoteOptions(kPeerTag));
  target.expectNewer(local, targetTombstone);
  control.expectNewer(local, controlRib);
  EXPECT_TRUE(lab.awaitRouteAbsent(kPrefix, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kSource}, 0ms));
}

} // namespace
} // namespace openr::e2e
