/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <string>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <configerator/structs/neteng/config/gen-cpp2/routing_policy_types.h>
#include <openr/common/LsdbTypes.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

namespace policy = neteng::config::routing_policy;

constexpr std::chrono::seconds kConvergenceTimeout{20};
constexpr std::chrono::seconds kObservationWindow{2};
constexpr int kRpcTimeoutMs{5000};
constexpr char kRouter[] = "border";
constexpr char kSource[] = "source";
constexpr char kFiltered[] = "filtered";
constexpr char kControl[] = "control";
constexpr char kSourceArea[] = "A";
constexpr char kFilteredArea[] = "B";
constexpr char kControlArea[] = "C";
constexpr char kImportPolicy[] = "selective-import";
constexpr char kBlockedTagSet[] = "blocked-tags";
constexpr char kBlockedTag[] = "no-import";
constexpr char kAllowedTag[] = "export";

policy::PolicyConfig
selectiveImportPolicy() {
  policy::OpenrTag blocked;
  blocked.tagSet() = {kBlockedTag};
  policy::OpenrTags tags;
  tags.objects()->emplace(kBlockedTagSet, std::move(blocked));

  policy::FilterCriteria matchBlockedTag;
  matchBlockedTag.openrTags() = {kBlockedTagSet};
  matchBlockedTag.condition() = "matchAny";
  matchBlockedTag.condition_id() = policy::RuleCondition::matchAny;
  matchBlockedTag.operation() = "subset";
  matchBlockedTag.operation_id() = policy::Operator::subset;

  policy::FilterRule deny;
  deny._name() = "deny-tagged";
  deny.condition() = "matchAll";
  deny.condition_id() = policy::RuleCondition::matchAll;
  deny.criteria() = {std::move(matchBlockedTag)};
  deny.ruleMatchAction() = "deny";
  deny.ruleMatchAction_id() = policy::RuleAction::deny;
  deny.ruleMissAction() = "nextRule";
  deny.ruleMissAction_id() = policy::RuleAction::nextRule;

  policy::FilterRule allow;
  allow._name() = "allow-remaining";
  allow.condition() = "matchAll";
  allow.condition_id() = policy::RuleCondition::matchAll;
  allow.ruleMatchAction() = "allow";
  allow.ruleMatchAction_id() = policy::RuleAction::allow;
  allow.ruleMissAction() = "deny";
  allow.ruleMissAction_id() = policy::RuleAction::deny;

  policy::Filter import;
  import.ruleset() = {std::move(deny), std::move(allow)};
  import.rulesetMissAction() = "deny";
  import.rulesetMissAction_id() = policy::RuleAction::deny;
  policy::Filters propagation;
  propagation.objects()->emplace(kImportPolicy, std::move(import));

  policy::PolicyConfig config;
  config.definitions()->openrTag() = std::move(tags);
  config.filters()->routePropagationPolicy() = std::move(propagation);
  return config;
}

Topology
policyTopology(std::int32_t& kvStorePort) {
  NodeOptions border;
  border.areas = {kSourceArea, kFilteredArea, kControlArea};
  border.customizeConfig = [&kvStorePort](thrift::OpenrConfig& config) {
    kvStorePort = config.thrift_server()->kvstore_peer_port().value();
    config.area_policies() = selectiveImportPolicy();
    for (auto& area : *config.areas()) {
      if (*area.area_id() == kFilteredArea) {
        area.import_policy_name() = kImportPolicy;
      }
    }
  };
  TopologyBuilder topology{"prefix-import"};
  topology.router(kRouter, border);
  for (const auto& [peer, area] :
       {std::pair{kSource, kSourceArea},
        std::pair{kFiltered, kFilteredArea},
        std::pair{kControl, kControlArea}}) {
    NodeOptions peerOptions;
    peerOptions.areas = {area};
    LinkOptions linkOptions;
    linkOptions.area = area;
    topology.peer(peer, peerOptions).link(kRouter, peer, linkOptions);
  }
  return topology.build();
}

std::string
prefixKey(const char* cidr, const char* area) {
  return PrefixKey(kRouter, folly::IPAddress::createNetwork(cidr), area)
      .getPrefixKeyV2();
}

TEST(PrefixManagerPolicyE2ETest, FiltersRedistributionOnlyInTargetArea) {
  constexpr char kLocal[] = "2001:db8:30::1/128";
  constexpr char kAllowed[] = "2001:db8:31::/64";
  constexpr char kDenied[] = "2001:db8:32::/64";

  std::int32_t kvStorePort{0};
  OpenrE2eLab lab{policyTopology(kvStorePort)};
  lab.start();
  ASSERT_GT(kvStorePort, 0);
  for (const auto* peer : {kSource, kFiltered, kControl}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kConvergenceTimeout))
        << peer;
  }

  lab.advertiseLocalPrefix(kLocal);
  for (const auto* peer : {kSource, kFiltered, kControl}) {
    ASSERT_TRUE(lab.awaitPeerPrefix(
        peer, kLocal, /*isAdvertised=*/true, kConvergenceTimeout))
        << peer;
  }
  lab.withdrawLocalPrefix(kLocal);
  for (const auto* peer : {kSource, kFiltered, kControl}) {
    ASSERT_TRUE(lab.awaitPeerPrefix(
        peer, kLocal, /*isAdvertised=*/false, kConvergenceTimeout))
        << peer;
  }

  PrefixOptions denied;
  denied.tags = {kBlockedTag};
  lab.advertisePrefix(kSource, kDenied, denied);
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kControl, kDenied, /*isAdvertised=*/true, kConvergenceTimeout));
  PrefixOptions allowed;
  allowed.tags = {kAllowedTag};
  lab.advertisePrefix(kSource, kAllowed, allowed);
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kFiltered, kAllowed, /*isAdvertised=*/true, kConvergenceTimeout));
  for (const auto* prefix : {kAllowed, kDenied}) {
    ASSERT_TRUE(
        lab.awaitProgrammedRoute(prefix, {kSource}, kConvergenceTimeout))
        << prefix;
  }
  EXPECT_FALSE(lab.awaitPeerPrefix(
      kFiltered, kDenied, /*isAdvertised=*/true, kObservationWindow));

  /* An exact-key read distinguishes a missing key from a withdrawal record. */
  folly::EventBase eventBase;
  auto socket = folly::AsyncSocket::newSocket(
      &eventBase,
      "::1",
      static_cast<std::uint16_t>(kvStorePort),
      kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  apache::thrift::Client<thrift::KvStoreService> client{std::move(channel)};
  const auto allowedKey = prefixKey(kAllowed, kFilteredArea);
  const auto deniedKey = prefixKey(kDenied, kFilteredArea);
  thrift::Publication filtered;
  client.sync_getKvStoreKeyValsArea(
      filtered, {allowedKey, deniedKey}, kFilteredArea);
  EXPECT_FALSE(filtered.keyVals()->contains(deniedKey));
  EXPECT_TRUE(filtered.keyVals()->contains(allowedKey));

  lab.withdrawPrefix(kSource, kDenied);
  ASSERT_TRUE(lab.awaitRouteAbsent(kDenied, kConvergenceTimeout));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kControl, kDenied, /*isAdvertised=*/false, kConvergenceTimeout));
  EXPECT_TRUE(
      lab.awaitProgrammedRoute(kAllowed, {kSource}, kConvergenceTimeout));
}

} // namespace
} // namespace openr::e2e
