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
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <configerator/structs/neteng/config/gen-cpp2/routing_policy_types.h>
#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

namespace policy = neteng::config::routing_policy;
using Clock = std::chrono::steady_clock;
using KvStoreClient = apache::thrift::Client<thrift::KvStoreService>;

constexpr std::chrono::seconds kTimeout{30};
constexpr std::chrono::seconds kObserve{2};
constexpr std::chrono::milliseconds kSnapshot{0};
constexpr int kRpcTimeoutMs{5000};
constexpr char kRouter[] = "dut";
constexpr char kSource[] = "origin";
constexpr char kTarget[] = "target";
constexpr char kControl[] = "control";
constexpr char kSourceArea[] = "A";
constexpr char kTargetArea[] = "B";
constexpr char kControlArea[] = "C";
constexpr char kUpstreamArea[] = "upstream";
constexpr char kImportPolicy[] = "permit-marked";
constexpr char kPermitTag[] = "permit-in-b";
constexpr char kServiceTag[] = "service";
constexpr char kRecoveredTag[] = "service-restored";

policy::PolicyConfig
permitMarkedPolicy() {
  policy::OpenrTag permit;
  permit.tagSet() = {kPermitTag};
  policy::OpenrTags tags;
  tags.objects()->emplace("permit", std::move(permit));

  policy::FilterCriteria criterion;
  criterion.openrTags() = {"permit"};
  criterion.condition() = "matchAny";
  criterion.condition_id() = policy::RuleCondition::matchAny;
  criterion.operation() = "subset";
  criterion.operation_id() = policy::Operator::subset;

  policy::FilterRule rule;
  rule._name() = "permit-tagged";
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
  policy::Filters propagation;
  propagation.objects()->emplace(kImportPolicy, std::move(filter));
  policy::PolicyConfig config;
  config.definitions()->openrTag() = std::move(tags);
  config.filters()->routePropagationPolicy() = std::move(propagation);
  return config;
}

Topology
threeAreaTopology(std::uint16_t& kvStorePort, bool applyImportPolicy) {
  NodeOptions dut;
  dut.areas = {kSourceArea, kTargetArea, kControlArea};
  dut.customizeConfig = [&kvStorePort,
                         applyImportPolicy](thrift::OpenrConfig& config) {
    kvStorePort = static_cast<std::uint16_t>(
        config.thrift_server()->kvstore_peer_port().value());
    if (applyImportPolicy) {
      config.area_policies() = permitMarkedPolicy();
      for (auto& area : *config.areas()) {
        if (*area.area_id() == kTargetArea) {
          area.import_policy_name() = kImportPolicy;
        }
      }
    }
  };
  TopologyBuilder topology{"prefix-redistribution"};
  topology.realNode(kRouter, dut);
  for (const auto& [peer, area] :
       {std::pair{kSource, kSourceArea},
        std::pair{kTarget, kTargetArea},
        std::pair{kControl, kControlArea}}) {
    NodeOptions peerOptions;
    peerOptions.areas = {area};
    LinkOptions link;
    link.area = area;
    topology.syntheticNode(peer, peerOptions).link(kRouter, peer, link);
  }
  return topology.build();
}

void
awaitPeers(OpenrE2eLab& lab) {
  for (const auto* peer : {kSource, kTarget, kControl}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kTimeout)) << peer;
  }
}

class KvStoreReader {
 public:
  explicit KvStoreReader(std::uint16_t port) : client_{makeChannel(port)} {}

  std::optional<thrift::Value>
  read(const char* node, const char* cidr, const char* area) {
    const auto key =
        PrefixKey(node, folly::IPAddress::createNetwork(cidr), area)
            .getPrefixKeyV2();
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(publication, {key}, area);
    const auto it = publication.keyVals()->find(key);
    if (it == publication.keyVals()->end()) {
      return std::nullopt;
    }
    return it->second;
  }

 private:
  auto
  makeChannel(std::uint16_t port) -> apache::thrift::RocketClientChannel::Ptr {
    auto socket =
        folly::AsyncSocket::newSocket(&eventBase_, "::1", port, kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    return channel;
  }

  folly::EventBase eventBase_;
  KvStoreClient client_;
};

thrift::PrefixDatabase
decode(const thrift::Value& value) {
  apache::thrift::CompactSerializer serializer;
  return readThriftObjStr<thrift::PrefixDatabase>(
      value.value().value(), serializer);
}

void
expectExport(
    const thrift::Value& value,
    const char* cidr,
    const PrefixOptions& input,
    const std::vector<std::string>& expectedStack) {
  const auto db = decode(value);
  ASSERT_EQ(kRouter, *db.thisNodeName());
  ASSERT_FALSE(*db.deletePrefix());
  ASSERT_EQ(1, db.prefixEntries()->size());
  const auto& entry = db.prefixEntries()->front();
  EXPECT_EQ(
      folly::IPAddress::createNetwork(cidr), toIPNetwork(*entry.prefix()));
  EXPECT_EQ(thrift::PrefixType::RIB, *entry.type());
  EXPECT_EQ(expectedStack, *entry.area_stack());
  auto expectedMetrics = input.attributes.metrics.value();
  expectedMetrics.distance() = *expectedMetrics.distance() + 1;
  EXPECT_EQ(expectedMetrics, *entry.metrics());
  EXPECT_EQ(thrift::PrefixForwardingType::IP, *entry.forwardingType());
  EXPECT_EQ(
      thrift::PrefixForwardingAlgorithm::SP_ECMP, *entry.forwardingAlgorithm());
  EXPECT_FALSE(entry.minNexthop().has_value());
  EXPECT_FALSE(entry.weight().has_value());
  const std::set<std::string> expectedTags(
      input.tags.begin(), input.tags.end());
  EXPECT_EQ(expectedTags, *entry.tags());
}

PrefixOptions
sourceAttributes() {
  PrefixOptions input;
  input.tags = {kServiceTag};
  auto& metrics = input.attributes.metrics.emplace();
  metrics.source_preference() = 75;
  metrics.path_preference() = 200;
  metrics.distance() = 17;
  input.attributes.minNextHops = 1;
  input.attributes.weight = 7;
  return input;
}

TEST(
    PrefixRedistributionE2ETest, PreservesStackOrderAndSuppressesVisitedAreas) {
  constexpr char kStacked[] = "2001:db8:180::/64";
  constexpr char kUnblocked[] = "2001:db8:181::/64";
  std::uint16_t kvStorePort{0};
  OpenrE2eLab lab{threeAreaTopology(kvStorePort, /*applyImportPolicy=*/false)};
  lab.start();
  ASSERT_NO_FATAL_FAILURE(awaitPeers(lab));
  ASSERT_NE(0, kvStorePort);
  KvStoreReader kvStore{kvStorePort};

  auto unblocked = sourceAttributes();
  unblocked.attributes.areaStack = {kUpstreamArea};
  auto stacked = unblocked;
  stacked.attributes.areaStack.emplace_back(kTargetArea);
  lab.advertisePrefix(kSource, kStacked, stacked);
  lab.advertisePrefix(kSource, kUnblocked, unblocked);
  for (const auto* prefix : {kStacked, kUnblocked}) {
    ASSERT_TRUE(lab.awaitProgrammedRoute(prefix, {kSource}, kTimeout))
        << prefix;
    ASSERT_TRUE(
        lab.awaitPeerPrefix(kControl, prefix, /*isAdvertised=*/true, kTimeout))
        << prefix;
  }
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kTarget, kUnblocked, /*isAdvertised=*/true, kTimeout));

  const auto input = kvStore.read(kSource, kStacked, kSourceArea);
  ASSERT_TRUE(input);
  const auto sourceDb = decode(*input);
  ASSERT_EQ(1, sourceDb.prefixEntries()->size());
  const auto& sourceEntry = sourceDb.prefixEntries()->front();
  EXPECT_EQ(thrift::PrefixType::LOOPBACK, *sourceEntry.type());
  EXPECT_EQ(
      stacked.attributes.minNextHops, sourceEntry.minNexthop().to_optional());
  EXPECT_EQ(stacked.attributes.weight, sourceEntry.weight().to_optional());

  const auto exported = kvStore.read(kRouter, kStacked, kControlArea);
  ASSERT_TRUE(exported);
  expectExport(
      *exported, kStacked, stacked, {kUpstreamArea, kTargetArea, kSourceArea});
  const auto control = kvStore.read(kRouter, kUnblocked, kTargetArea);
  ASSERT_TRUE(control);
  expectExport(*control, kUnblocked, unblocked, {kUpstreamArea, kSourceArea});

  EXPECT_FALSE(
      lab.awaitPeerPrefix(kTarget, kStacked, /*isAdvertised=*/true, kObserve));
  EXPECT_FALSE(
      lab.awaitPeerPrefix(kSource, kStacked, /*isAdvertised=*/true, kObserve));
  EXPECT_FALSE(kvStore.read(kRouter, kStacked, kTargetArea));
  EXPECT_FALSE(kvStore.read(kRouter, kStacked, kSourceArea));
  EXPECT_FALSE(kvStore.read(kRouter, kUnblocked, kSourceArea));

  lab.withdrawPrefix(kSource, kStacked);
  ASSERT_TRUE(lab.awaitRouteAbsent(kStacked, kTimeout));
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kControl, kStacked, /*isAdvertised=*/false, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kUnblocked, {kSource}, kSnapshot));
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kTarget, kUnblocked, /*isAdvertised=*/true, kSnapshot));
}

void
expectFibRetained(OpenrE2eLab& lab, const char* cidr) {
  const auto deadline = Clock::now() + kObserve;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call) {
      return;
    }
    if (!call->accepted) {
      continue;
    }
    const auto& prefixes = call->prefixes;
    const bool contains =
        std::find(prefixes.begin(), prefixes.end(), cidr) != prefixes.end();
    if (call->method == "deleteUnicastRoutes") {
      EXPECT_FALSE(contains) << cidr;
    } else if (call->method == "syncFib") {
      EXPECT_TRUE(contains) << cidr;
    }
  }
}

TEST(PrefixRedistributionE2ETest, PolicyFlipTombstonesOnlyTheTargetExport) {
  constexpr char kPrefix[] = "2001:db8:182::/64";
  std::uint16_t kvStorePort{0};
  OpenrE2eLab lab{threeAreaTopology(kvStorePort, /*applyImportPolicy=*/true)};
  lab.start();
  ASSERT_NO_FATAL_FAILURE(awaitPeers(lab));
  ASSERT_NE(0, kvStorePort);
  KvStoreReader kvStore{kvStorePort};

  auto input = sourceAttributes();
  input.tags.emplace_back(kPermitTag);
  lab.advertisePrefix(kSource, kPrefix, input);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kPrefix, {kSource}, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kTarget, kPrefix, /*isAdvertised=*/true, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kControl, kPrefix, /*isAdvertised=*/true, kTimeout));
  const auto initial = kvStore.read(kRouter, kPrefix, kTargetArea);
  ASSERT_TRUE(initial);
  expectExport(*initial, kPrefix, input, {kSourceArea});
  const auto initialSource = kvStore.read(kSource, kPrefix, kSourceArea);
  ASSERT_TRUE(initialSource);
  lab.startFibServiceObservation();

  input.tags = {kServiceTag};
  lab.advertisePrefix(kSource, kPrefix, input);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kTarget, kPrefix, /*isAdvertised=*/false, kTimeout));
  const auto denied = kvStore.read(kRouter, kPrefix, kTargetArea);
  ASSERT_TRUE(denied);
  const auto tombstone = decode(*denied);
  ASSERT_TRUE(*tombstone.deletePrefix());
  ASSERT_EQ(kRouter, *tombstone.thisNodeName());
  ASSERT_EQ(1, tombstone.prefixEntries()->size());
  EXPECT_EQ(
      folly::IPAddress::createNetwork(kPrefix),
      toIPNetwork(*tombstone.prefixEntries()->front().prefix()));
  EXPECT_LT(*initial->version(), *denied->version());
  const auto changedSource = kvStore.read(kSource, kPrefix, kSourceArea);
  ASSERT_TRUE(changedSource);
  EXPECT_LT(*initialSource->version(), *changedSource->version());
  EXPECT_FALSE(*decode(*changedSource).deletePrefix());
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefix, {kSource}, kSnapshot));
  EXPECT_TRUE(
      lab.awaitPeerPrefix(kControl, kPrefix, /*isAdvertised=*/true, kSnapshot));
  EXPECT_FALSE(
      lab.awaitPeerPrefix(kControl, kPrefix, /*isAdvertised=*/false, kObserve));

  input.tags = {kPermitTag, kRecoveredTag};
  lab.advertisePrefix(kSource, kPrefix, input);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kTarget, kPrefix, /*isAdvertised=*/true, kTimeout));
  const auto restored = kvStore.read(kRouter, kPrefix, kTargetArea);
  ASSERT_TRUE(restored);
  EXPECT_LT(*denied->version(), *restored->version());
  expectExport(*restored, kPrefix, input, {kSourceArea});
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefix, {kSource}, kSnapshot));
  EXPECT_TRUE(
      lab.awaitPeerPrefix(kControl, kPrefix, /*isAdvertised=*/true, kSnapshot));
  expectFibRetained(lab, kPrefix);
}

} // namespace
} // namespace openr::e2e
