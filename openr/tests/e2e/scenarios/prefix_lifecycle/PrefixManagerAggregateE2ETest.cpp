/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr std::chrono::seconds kTimeout{30};
constexpr std::chrono::seconds kObservationWindow{2};
constexpr char kPrimary[] = "primary";
constexpr char kAlternate[] = "alternate";
constexpr char kObserver[] = "observer";

thrift::OriginatedPrefix
aggregate(const char* cidr, std::int16_t minimumSupport) {
  thrift::OriginatedPrefix prefix;
  prefix.prefix() = cidr;
  prefix.minimum_supporting_routes() = minimumSupport;
  return prefix;
}

Topology
aggregateTopology(std::vector<thrift::OriginatedPrefix> prefixes) {
  NodeOptions router;
  router.customizeConfig =
      [prefixes = std::move(prefixes)](thrift::OpenrConfig& config) {
        config.originated_prefixes() = prefixes;
      };
  return TopologyBuilder{"prefix-aggregation"}
      .router("dut", router)
      .peer(kPrimary)
      .peer(kAlternate)
      .peer(kObserver)
      .link("dut", kPrimary)
      .link("dut", kAlternate)
      .link("dut", kObserver)
      .build();
}

TEST(
    PrefixManagerAggregateE2ETest, DistinctSupportCrossesThresholdAndRecovers) {
  constexpr char kAggregate[] = "2001:db8:10::/48";
  constexpr char kFirst[] = "2001:db8:10:1::/64";
  constexpr char kSecond[] = "2001:db8:10:2::/64";
  constexpr char kOutside[] = "2001:db8:11::/64";

  OpenrE2eLab lab{aggregateTopology({aggregate(kAggregate, 2)})};
  lab.start();
  for (const auto* peer : {kPrimary, kAlternate, kObserver}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kTimeout)) << peer;
  }

  lab.advertisePrefix(kPrimary, kFirst);
  lab.advertisePrefix(kAlternate, kFirst);
  lab.advertisePrefix(kPrimary, kOutside);
  ASSERT_TRUE(
      lab.awaitProgrammedRoute(kFirst, {kPrimary, kAlternate}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kOutside, {kPrimary}, kTimeout));
  // Two next hops and an unrelated route still give one supporting prefix.
  ASSERT_FALSE(lab.awaitPeerPrefix(
      kObserver, kAggregate, /*isAdvertised=*/true, kObservationWindow));

  lab.advertisePrefix(kPrimary, kSecond);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kSecond, {kPrimary}, kTimeout));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kObserver, kAggregate, /*isAdvertised=*/true, kTimeout));

  lab.withdrawPrefix(kPrimary, kFirst);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kFirst, {kAlternate}, kTimeout));
  EXPECT_FALSE(lab.awaitPeerPrefix(
      kObserver, kAggregate, /*isAdvertised=*/false, kObservationWindow));

  lab.withdrawPrefix(kPrimary, kSecond);
  ASSERT_TRUE(lab.awaitRouteAbsent(kSecond, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kFirst, {kAlternate}, kTimeout));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kObserver, kAggregate, /*isAdvertised=*/false, kTimeout));

  lab.advertisePrefix(kPrimary, kSecond);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kSecond, {kPrimary}, kTimeout));
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kObserver, kAggregate, /*isAdvertised=*/true, kTimeout));
}

TEST(
    PrefixManagerAggregateE2ETest, OverlappingAggregatesHaveIndependentCounts) {
  constexpr char kBroad[] = "2001:db8:20::/48";
  constexpr char kNarrow[] = "2001:db8:20:1::/64";
  constexpr char kSharedA[] = "2001:db8:20:1::1/128";
  constexpr char kSharedB[] = "2001:db8:20:1::2/128";
  constexpr char kBroadOnlyA[] = "2001:db8:20:2::/64";
  constexpr char kBroadOnlyB[] = "2001:db8:20:3::/64";

  OpenrE2eLab lab{
      aggregateTopology({aggregate(kBroad, 3), aggregate(kNarrow, 2)})};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kPrimary, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kObserver, /*isUp=*/true, kTimeout));

  for (const auto* prefix : {kSharedA, kSharedB, kBroadOnlyA, kBroadOnlyB}) {
    lab.advertisePrefix(kPrimary, prefix);
    ASSERT_TRUE(lab.awaitProgrammedRoute(prefix, {kPrimary}, kTimeout))
        << prefix;
  }
  for (const auto* prefix : {kBroad, kNarrow}) {
    ASSERT_TRUE(
        lab.awaitPeerPrefix(kObserver, prefix, /*isAdvertised=*/true, kTimeout))
        << prefix;
  }

  lab.withdrawPrefix(kPrimary, kSharedB);
  ASSERT_TRUE(lab.awaitRouteAbsent(kSharedB, kTimeout));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kObserver, kNarrow, /*isAdvertised=*/false, kTimeout));
  EXPECT_FALSE(lab.awaitPeerPrefix(
      kObserver, kBroad, /*isAdvertised=*/false, kObservationWindow));

  lab.advertisePrefix(kPrimary, kSharedB);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kSharedB, {kPrimary}, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kObserver, kNarrow, /*isAdvertised=*/true, kTimeout));

  for (const auto* prefix : {kBroadOnlyA, kBroadOnlyB}) {
    lab.withdrawPrefix(kPrimary, prefix);
    ASSERT_TRUE(lab.awaitRouteAbsent(prefix, kTimeout)) << prefix;
  }
  for (const auto* prefix : {kSharedA, kSharedB}) {
    EXPECT_TRUE(lab.awaitProgrammedRoute(prefix, {kPrimary}, kTimeout))
        << prefix;
  }
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kObserver, kBroad, /*isAdvertised=*/false, kTimeout));
  EXPECT_FALSE(lab.awaitPeerPrefix(
      kObserver, kNarrow, /*isAdvertised=*/false, kObservationWindow));
}

} // namespace
} // namespace openr::e2e
