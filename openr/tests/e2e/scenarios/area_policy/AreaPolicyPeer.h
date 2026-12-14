/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <cstdint>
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
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <configerator/structs/neteng/config/gen-cpp2/routing_policy_types.h>
#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e::area_policy_test {

namespace policy = neteng::config::routing_policy;
using KvStoreClient = apache::thrift::Client<thrift::KvStoreService>;
inline constexpr auto kTimeout = std::chrono::seconds{20};
inline constexpr auto kQuiet = std::chrono::seconds{2};
inline constexpr char kDut[] = "dut";
inline constexpr char kSource[] = "origin";
inline constexpr char kWitness[] = "witness";
inline constexpr char kTarget[] = "target";
inline constexpr char kControl[] = "control";
inline constexpr char kImportPolicy[] = "area-b-import";
inline constexpr char kOriginIf[] = "dut-origin";
inline constexpr char kWitnessIf[] = "dut-witness";
inline constexpr char kOriginV6[] = "fe80::a2";
inline constexpr char kWitnessV6[] = "fe80::b2";

inline policy::FilterRule
allowRule(const char* name, std::vector<policy::FilterCriteria> criteria) {
  policy::FilterRule rule;
  rule._name() = name;
  rule.condition() = "matchAll";
  rule.condition_id() = policy::RuleCondition::matchAll;
  rule.ruleMatchAction() = "allow";
  rule.ruleMatchAction_id() = policy::RuleAction::allow;
  rule.ruleMissAction() = "deny";
  rule.ruleMissAction_id() = policy::RuleAction::deny;
  rule.criteria() = std::move(criteria);
  return rule;
}

inline policy::Filter
rules(std::vector<policy::FilterRule> terms) {
  policy::Filter filter;
  filter.ruleset() = std::move(terms);
  filter.rulesetMissAction() = "deny";
  filter.rulesetMissAction_id() = policy::RuleAction::deny;
  return filter;
}

inline policy::Filter
regexFilter(const char* expression) {
  policy::FilterCriteria criterion;
  criterion.regex() = expression;
  return rules({allowRule("regex", {criterion})});
}

inline Topology
makeTopology(std::uint16_t& port, policy::PolicyConfig areaPolicy) {
  NodeOptions dut;
  dut.areas = {"A", "B", "C"};
  dut.customizeConfig =
      [&port, areaPolicy = std::move(areaPolicy)](thrift::OpenrConfig& config) {
        port = config.thrift_server()->kvstore_peer_port().value();
        config.area_policies() = areaPolicy;
        for (auto& area : *config.areas()) {
          if (*area.area_id() == "B") {
            area.import_policy_name() = kImportPolicy;
          }
        }
      };
  TopologyBuilder topology{"area-policy"};
  topology.realNode(kDut, dut);
  for (const auto& [peer, area] :
       {std::pair{kSource, "A"},
        {kWitness, "A"},
        {kTarget, "B"},
        {kControl, "C"}}) {
    NodeOptions options;
    options.areas = {area};
    LinkOptions link;
    link.area = area;
    if (std::string_view{peer} == kSource) {
      link.first.interfaceName = kOriginIf;
      link.second.addresses = {folly::IPAddress::createNetwork(
          std::string{kOriginV6} + "/64", -1, /*mask=*/false)};
    } else if (std::string_view{peer} == kWitness) {
      link.first.interfaceName = kWitnessIf;
      link.second.addresses = {folly::IPAddress::createNetwork(
          std::string{kWitnessV6} + "/64", -1, /*mask=*/false)};
    }
    topology.syntheticNode(peer, options).link(kDut, peer, link);
  }
  return topology.build();
}

inline void
awaitPeers(OpenrE2eLab& lab) {
  for (const auto* peer : {kSource, kWitness, kTarget, kControl}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kTimeout)) << peer;
  }
}

inline void
awaitInitialSync(OpenrE2eLab& lab) {
  const auto call = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(call) << "Missing initial sync after KvStore peer discovery";
  EXPECT_EQ("syncFib", call->method);
  EXPECT_TRUE(call->accepted);
}

class ReceivingPeer {
 public:
  ReceivingPeer(std::uint16_t dutPort, const char* peer, const char* area)
      : area_{area}, client_{channel(peerPort(dutPort, peer))} {}

  std::optional<thrift::Value>
  read(const char* cidr) {
    const auto key =
        PrefixKey(kDut, folly::IPAddress::createNetwork(cidr), area_)
            .getPrefixKeyV2();
    thrift::Publication result;
    client_.sync_getKvStoreKeyValsArea(result, {key}, area_);
    const auto found = result.keyVals()->find(key);
    if (found == result.keyVals()->end()) {
      return std::nullopt;
    }
    return found->second;
  }

 private:
  auto
  channel(std::uint16_t port) -> apache::thrift::RocketClientChannel::Ptr {
    auto socket = folly::AsyncSocket::newSocket(&eventBase_, "::1", port, 5000);
    auto conn =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    conn->setTimeout(5000);
    return conn;
  }

  std::uint16_t
  peerPort(std::uint16_t dutPort, const char* peer) {
    KvStoreClient dut{channel(dutPort)};
    thrift::PeersMap peers;
    dut.sync_getKvStorePeersArea(peers, area_);
    return peers.at(peer).ctrlPort().value();
  }

  const std::string area_;
  folly::EventBase eventBase_;
  KvStoreClient client_;
};

inline PrefixOptions
input(std::vector<std::string> tags, std::vector<std::string> stack) {
  PrefixOptions options;
  options.tags = std::move(tags);
  options.attributes.areaStack = std::move(stack);
  auto& metrics = options.attributes.metrics.emplace();
  metrics.source_preference() = 75;
  metrics.path_preference() = 200;
  metrics.distance() = 17;
  return options;
}

inline thrift::PrefixEntry
untouchedExport(const char* cidr, const PrefixOptions& options) {
  thrift::PrefixEntry entry;
  entry.prefix() = toIpPrefix(cidr);
  entry.type() = thrift::PrefixType::RIB;
  entry.metrics() = options.attributes.metrics.value();
  entry.metrics()->distance() = 18;
  entry.tags()->insert(options.tags.begin(), options.tags.end());
  entry.area_stack() = options.attributes.areaStack;
  entry.area_stack()->emplace_back("A");
  return entry;
}

inline void
expectExport(
    const thrift::Value& value,
    const thrift::PrefixEntry& expected,
    bool deleted = false) {
  EXPECT_EQ(kDut, *value.originatorId());
  ASSERT_TRUE(value.value().has_value());
  const auto db =
      apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
          *value.value());
  EXPECT_EQ(kDut, *db.thisNodeName());
  EXPECT_EQ(deleted, *db.deletePrefix());
  EXPECT_EQ(std::vector{expected}, *db.prefixEntries());
}

} // namespace openr::e2e::area_policy_test
