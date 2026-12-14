/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/scenarios/area_policy/AreaPolicyPeer.h>

#include <chrono>
#include <cstdint>

namespace openr::e2e::area_policy_test {
namespace {

using namespace std::chrono_literals;
constexpr char kFirst[] = "2001:db8:179:1::/64";
constexpr char kExtraTag[] = "2001:db8:179:2::/64";
constexpr char kOtherStack[] = "2001:db8:179:3::/64";
constexpr char kDenied[] = "2001:db8:179:4::/64";
constexpr char kMarker[] = "2001:db8:179:5::/64";

policy::FilterCriteria
exactTags(std::vector<std::string> names, policy::RuleCondition condition) {
  policy::FilterCriteria tags;
  tags.openrTags() = std::move(names);
  tags.condition() =
      condition == policy::RuleCondition::matchAll ? "matchAll" : "matchAny";
  tags.condition_id() = condition;
  tags.operation() = "exact";
  tags.operation_id() = policy::Operator::exact;
  return tags;
}

policy::FilterCriteria
areaStack(const char* filter) {
  policy::FilterCriteria stack;
  stack.openrAreaStackFilters() = {filter};
  stack.condition() = "matchAll";
  stack.condition_id() = policy::RuleCondition::matchAll;
  return stack;
}

policy::FilterTransform
tagAction(const char* tagSet, policy::Operator op) {
  policy::FilterTransform transform;
  transform.openrTags() = {tagSet};
  transform.operation() = op == policy::Operator::rewrite ? "rewrite" : "add";
  transform.operation_id() = op;
  return transform;
}

policy::PolicyConfig
multiTermPolicy() {
  policy::PolicyConfig config;
  auto& tags = *config.definitions()->openrTag().emplace().objects();
  tags["red"].tagSet() = {"red"};
  tags["edge"].tagSet() = {"edge"};
  tags["red-edge"].tagSet() = {"red", "edge"};
  tags["extra"].tagSet() = {"red", "edge", "extra"};
  tags["first"].tagSet() = {"term-1"};
  tags["fallback"].tagSet() = {"term-2"};

  auto& filters = *config.filters();
  auto& areaFilters = *filters.openrAreaStackFilters().emplace().objects();
  areaFilters["west"] = regexFilter("^west A$");
  areaFilters["west-east"] = regexFilter("^(west|east) A$");
  auto first = allowRule(
      "west-exact",
      {exactTags({"red", "edge"}, policy::RuleCondition::matchAll),
       areaStack("west")});
  first.ruleMissAction() = "nextRule";
  first.ruleMissAction_id() = policy::RuleAction::nextRule;
  first.transform() = {tagAction("first", policy::Operator::rewrite)};
  auto fallback = allowRule(
      "eligible-fallback",
      {exactTags({"red-edge", "extra"}, policy::RuleCondition::matchAny),
       areaStack("west-east")});
  fallback.transform() = {tagAction("fallback", policy::Operator::add)};
  filters.routePropagationPolicy().emplace().objects()[kImportPolicy] =
      rules({first, fallback});
  return config;
}

void
expectLiveExport(
    OpenrE2eLab& lab,
    ReceivingPeer& receiver,
    const char* peer,
    const char* cidr,
    const thrift::PrefixEntry& expected) {
  SCOPED_TRACE(std::string{peer} + " " + cidr);
  ASSERT_TRUE(lab.awaitPeerPrefix(peer, cidr, /*isAdvertised=*/true, kTimeout));
  const auto received = receiver.read(cidr);
  ASSERT_TRUE(received);
  expectExport(*received, expected);
}

TEST(AreaPolicyTermsE2ETest, AppliesExactTagsAndAreaStacksWithFallthrough) {
  std::uint16_t port{0};
  OpenrE2eLab lab{makeTopology(port, multiTermPolicy())};
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_NO_FATAL_FAILURE(awaitPeers(lab));
  ASSERT_NO_FATAL_FAILURE(awaitInitialSync(lab));
  ASSERT_NE(0, port);
  ReceivingPeer target{port, kTarget, "B"};
  ReceivingPeer control{port, kControl, "C"};
  ASSERT_FALSE(target.read(kDenied));

  struct Probe {
    const char* prefix;
    PrefixOptions options;
    std::set<std::string> targetTags;
  };
  const std::vector probes{
      Probe{kFirst, input({"red", "edge"}, {"west"}), {"term-1"}},
      Probe{
          kExtraTag,
          input({"red", "edge", "extra"}, {"west"}),
          {"red", "edge", "extra", "term-2"}},
      Probe{
          kOtherStack,
          input({"red", "edge"}, {"east"}),
          {"red", "edge", "term-2"}},
      Probe{kDenied, input({"red", "edge"}, {"north"}), {}},
      Probe{kMarker, input({"red", "edge"}, {"west"}), {"term-1"}},
  };
  for (const auto& [cidr, options, targetTags] : probes) {
    const auto* source = cidr == std::string_view{kMarker} ? kWitness : kSource;
    lab.advertisePrefix(source, cidr, options);
    ASSERT_TRUE(lab.awaitProgrammedRoute(cidr, {source}, kTimeout));
    auto expected = untouchedExport(cidr, options);
    ASSERT_NO_FATAL_FAILURE(
        expectLiveExport(lab, control, kControl, cidr, expected));
    if (!targetTags.empty()) {
      expected.tags() = targetTags;
      ASSERT_NO_FATAL_FAILURE(
          expectLiveExport(lab, target, kTarget, cidr, expected));
    }
  }

  EXPECT_FALSE(
      lab.awaitPeerPrefix(kTarget, kDenied, /*isAdvertised=*/true, kQuiet));
  // The receiver keeps the latest version, including a possible tombstone.
  EXPECT_FALSE(target.read(kDenied));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kDenied, {kSource}, 0ms));
}

} // namespace
} // namespace openr::e2e::area_policy_test
