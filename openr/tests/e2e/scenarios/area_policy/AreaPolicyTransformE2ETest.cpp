/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/scenarios/area_policy/AreaPolicyPeer.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <vector>

#include <openr/if/gen-cpp2/Platform_types.h>

namespace openr::e2e::area_policy_test {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
constexpr char kWeighted[] = "2001:db8:178:1::/64";
constexpr char kPlain[] = "2001:db8:178:2::/64";
constexpr char kMarker[] = "2001:db8:178:3::/64";
constexpr int32_t kCostLimit{1};
constexpr int32_t kOutsideCost{2};

policy::PolicyConfig
transformPolicy() {
  policy::PolicyConfig config;
  auto& definitions = *config.definitions();
  definitions.openrTag().emplace().objects()["added"].tagSet() = {"exported"};
  definitions.openrPathPreference()
      .emplace()
      .objects()["preferred"]
      .pathPreference() = 350;
  auto& range = definitions.openrIgpCostRange().emplace().objects()["direct"];
  range.minCost() = 1;
  range.maxCost() = kCostLimit;

  policy::FilterCriteria lengthRange;
  lengthRange.basePrefixIPv6() = "2001:db8:178::/48";
  lengthRange.minLengthIPv6() = 64;
  lengthRange.maxLengthIPv6() = 80;
  auto& filters = *config.filters();
  filters.prefixFilter().emplace().objects()["service"] =
      rules({allowRule("service-length", {lengthRange})});
  auto& tagFilters = *filters.openrTagFilters().emplace().objects();
  tagFilters.emplace("eligible", regexFilter("service:[a-z]+"));
  tagFilters.emplace("remove", regexFilter("temporary:[0-9]+"));

  policy::FilterCriteria prefix, tags, cost;
  prefix.prefixFilters() = {"service"};
  tags.openrTagFilters() = {"eligible"};
  for (auto* criterion : {&prefix, &tags}) {
    criterion->condition() = "matchAny";
    criterion->condition_id() = policy::RuleCondition::matchAny;
  }
  cost.openrIgpCostRange() = "direct";
  auto term = allowRule("direct-service", {prefix, tags, cost});

  policy::FilterTransform add, remove, preference, minimum, weight;
  add.openrTags() = {"added"};
  add.operation() = "add";
  add.operation_id() = policy::Operator::add;
  remove.openrTagFilters() = {"remove"};
  remove.operation() = "remove";
  remove.operation_id() = policy::Operator::remove;
  preference.openrPathPreference() = "preferred";
  minimum.openrMinNexthop() = 2;
  weight.openrAcceptWeight() = true;
  term.transform() = {add, remove, preference, minimum, weight};
  filters.routePropagationPolicy().emplace().objects()[kImportPolicy] =
      rules({term});
  return config;
}

thrift::PrefixEntry
transformedExport(const char* cidr, const PrefixOptions& options) {
  auto entry = untouchedExport(cidr, options);
  entry.metrics()->path_preference() = 350;
  entry.tags() = {"exported", "service:blue", "stable"};
  entry.minNexthop() = 2;
  entry.weight().from_optional(options.attributes.weight);
  return entry;
}

void
expectFibWrite(OpenrE2eLab& lab, const char* cidr, int32_t cost) {
  const bool witness = cidr != std::string_view{kWeighted};
  const auto dest = toIpPrefix(cidr);
  thrift::NextHopThrift expected;
  expected.address() =
      toBinaryAddress(folly::IPAddress{witness ? kWitnessV6 : kOriginV6});
  expected.address()->ifName() = witness ? kWitnessIf : kOriginIf;
  expected.area() = "A";
  expected.neighborNodeName() = witness ? kWitness : kSource;
  expected.metric() = cost;
  expected.cost() = cost;
  expected.weight() = 0;
  const auto deadline = Clock::now() + kTimeout;
  while (Clock::now() < deadline) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()));
    ASSERT_TRUE(call) << "No FibService write for " << cidr;
    EXPECT_EQ(static_cast<int16_t>(thrift::FibClient::OPENR), call->clientId);
    ASSERT_TRUE(call->accepted) << call->method;
    if (call->method == "deleteUnicastRoutes") {
      for (const auto* protectedPrefix : {kWeighted, kPlain}) {
        EXPECT_EQ(
            call->prefixes.end(),
            std::ranges::find(call->prefixes, protectedPrefix));
      }
      continue;
    }
    for (const auto& route : call->routes) {
      if (*route.dest() == dest) {
        EXPECT_TRUE(
            call->method == "syncFib" || call->method == "addUnicastRoutes");
        EXPECT_EQ(std::vector{expected}, *route.nextHops());
        EXPECT_FALSE(route.counterID().has_value());
        return;
      }
    }
  }
  FAIL() << "Missing FibService write for " << cidr;
}

void
expectBothExports(
    OpenrE2eLab& lab,
    ReceivingPeer& target,
    ReceivingPeer& control,
    const char* cidr,
    const PrefixOptions& options) {
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kTarget, cidr, /*isAdvertised=*/true, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kControl, cidr, /*isAdvertised=*/true, kTimeout));
  const auto atTarget = target.read(cidr);
  const auto atControl = control.read(cidr);
  ASSERT_TRUE(atTarget && atControl);
  expectExport(*atTarget, transformedExport(cidr, options));
  expectExport(*atControl, untouchedExport(cidr, options));
}

TEST(AreaPolicyTransformE2ETest, RewritesAttributesAndTracksIgpCostBoundary) {
  std::uint16_t port{0};
  OpenrE2eLab lab{makeTopology(port, transformPolicy())};
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_NO_FATAL_FAILURE(awaitPeers(lab));
  ASSERT_NO_FATAL_FAILURE(awaitInitialSync(lab));
  ASSERT_NE(0, port);
  ReceivingPeer target{port, kTarget, "B"};
  ReceivingPeer control{port, kControl, "C"};

  const auto plain =
      input({"service:blue", "temporary:42", "stable"}, {"west"});
  auto weighted = plain;
  weighted.attributes.minNextHops = 1;
  weighted.attributes.weight = 7;
  lab.startFibServiceObservation();
  lab.advertisePrefix(kSource, kWeighted, weighted);
  ASSERT_NO_FATAL_FAILURE(expectFibWrite(lab, kWeighted, kCostLimit));
  ASSERT_NO_FATAL_FAILURE(
      expectBothExports(lab, target, control, kWeighted, weighted));
  const auto initialTarget = target.read(kWeighted);
  const auto initialControl = control.read(kWeighted);
  ASSERT_TRUE(initialTarget && initialControl);

  lab.advertisePrefix(kWitness, kPlain, plain);
  ASSERT_NO_FATAL_FAILURE(expectFibWrite(lab, kPlain, kCostLimit));
  ASSERT_NO_FATAL_FAILURE(
      expectBothExports(lab, target, control, kPlain, plain));

  lab.setLinkMetric(kSource, kOutsideCost);
  ASSERT_NO_FATAL_FAILURE(expectFibWrite(lab, kWeighted, kOutsideCost));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kTarget, kWeighted, /*isAdvertised=*/false, kTimeout));
  const auto denied = target.read(kWeighted);
  ASSERT_TRUE(denied);
  EXPECT_LT(*initialTarget->version(), *denied->version());
  thrift::PrefixEntry tombstone;
  tombstone.prefix() = toIpPrefix(kWeighted);
  expectExport(*denied, tombstone, /*deleted=*/true);

  lab.advertisePrefix(kWitness, kMarker, plain);
  ASSERT_NO_FATAL_FAILURE(expectFibWrite(lab, kMarker, kCostLimit));
  ASSERT_NO_FATAL_FAILURE(
      expectBothExports(lab, target, control, kMarker, plain));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPlain, {kWitness}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kWeighted, {kSource}, 0ms));

  lab.clearLinkMetric(kSource);
  ASSERT_NO_FATAL_FAILURE(expectFibWrite(lab, kWeighted, kCostLimit));
  ASSERT_NO_FATAL_FAILURE(
      expectBothExports(lab, target, control, kWeighted, weighted));
  const auto recovered = target.read(kWeighted);
  const auto retained = control.read(kWeighted);
  ASSERT_TRUE(recovered && retained);
  EXPECT_LT(*denied->version(), *recovered->version());
  EXPECT_EQ(*initialControl->version(), *retained->version());
  EXPECT_EQ(
      initialControl->value().to_optional(), retained->value().to_optional());
}

} // namespace
} // namespace openr::e2e::area_policy_test
