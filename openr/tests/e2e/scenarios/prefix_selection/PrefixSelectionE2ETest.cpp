/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr std::chrono::seconds kTimeout{30};
constexpr char kTarget[] = "2001:db8:110::/64";
constexpr char kControl[] = "2001:db8:120::/64";

Topology
competingOrigins(bool selectByPrefixMetrics) {
  NodeOptions dut;
  dut.customizeConfig = [selectByPrefixMetrics](thrift::OpenrConfig& config) {
    config.enable_best_route_selection() = selectByPrefixMetrics;
  };
  LinkOptions betaLink;
  betaLink.name = "beta-link";
  betaLink.metric = 10;
  return TopologyBuilder{"prefix-selection"}
      .realNode("dut", dut)
      .syntheticNode("alpha")
      .syntheticNode("beta")
      .link("dut", "alpha")
      .link("dut", "beta", betaLink)
      .build();
}

PrefixOptions
preferences(int32_t path, int32_t source, int32_t distance, int32_t drain = 0) {
  PrefixOptions options;
  auto& metrics = options.attributes.metrics.emplace();
  metrics.path_preference() = path;
  metrics.source_preference() = source;
  metrics.distance() = distance;
  metrics.drain_metric() = drain;
  return options;
}

PrefixOptions
nextHopFloor(int64_t minimum) {
  PrefixOptions options;
  options.attributes.minNextHops = minimum;
  return options;
}

TEST(PrefixSelectionE2ETest, PathPreferencePrecedesSourcePreferenceAndSpf) {
  OpenrE2eLab lab{competingOrigins(/*selectByPrefixMetrics=*/true)};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  const auto alpha = preferences(/*path=*/100, /*source=*/500, /*distance=*/0);
  lab.advertisePrefix("alpha", kTarget, alpha);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.advertisePrefix(
      "beta", kTarget, preferences(/*path=*/200, /*source=*/1, /*distance=*/0));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));

  lab.advertisePrefix(
      "beta",
      kTarget,
      preferences(/*path=*/50, /*source=*/900, /*distance=*/0));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  const auto beta = preferences(/*path=*/100, /*source=*/501, /*distance=*/0);
  lab.advertisePrefix("beta", kTarget, beta);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.withdrawPrefix("beta", kTarget, beta);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(PrefixSelectionE2ETest, AdvertisedDistancePrecedesIntraAreaSpfCost) {
  OpenrE2eLab lab{competingOrigins(/*selectByPrefixMetrics=*/true)};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  lab.advertisePrefix(
      "alpha",
      kTarget,
      preferences(/*path=*/100, /*source=*/20, /*distance=*/10));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  lab.advertisePrefix(
      "beta",
      kTarget,
      preferences(/*path=*/100, /*source=*/20, /*distance=*/5));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));

  lab.advertisePrefix(
      "alpha",
      kTarget,
      preferences(/*path=*/100, /*source=*/20, /*distance=*/5));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(PrefixSelectionE2ETest, AdvertisedDrainStatePrecedesHigherPreference) {
  OpenrE2eLab lab{competingOrigins(/*selectByPrefixMetrics=*/true)};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  const auto alpha = preferences(/*path=*/500, /*source=*/100, /*distance=*/1);
  const auto beta = preferences(/*path=*/20, /*source=*/1, /*distance=*/10);
  lab.advertisePrefix("alpha", kTarget, alpha);
  lab.advertisePrefix("beta", kTarget, beta);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.advertisePrefix(
      "alpha",
      kTarget,
      preferences(/*path=*/500, /*source=*/100, /*distance=*/1, /*drain=*/1));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));

  lab.advertisePrefix(
      "beta",
      kTarget,
      preferences(/*path=*/20, /*source=*/1, /*distance=*/10, /*drain=*/1));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  lab.advertisePrefix("beta", kTarget, beta);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.advertisePrefix("alpha", kTarget, alpha);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(
    PrefixSelectionE2ETest, DisabledPrefixSelectionUsesSpfInsteadOfPreference) {
  OpenrE2eLab lab{competingOrigins(/*selectByPrefixMetrics=*/false)};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  lab.advertisePrefix(
      "beta",
      kTarget,
      preferences(/*path=*/500, /*source=*/100, /*distance=*/1));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.advertisePrefix(
      "alpha",
      kTarget,
      preferences(/*path=*/10, /*source=*/1, /*distance=*/100));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.setLinkMetric("beta-link", "beta", 1);
  lab.setLinkMetric("beta-link", "dut", 1);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));
}

TEST(PrefixSelectionE2ETest, MinimumNextHopsWithdrawsOnlyConstrainedPrefix) {
  LinkOptions alternate;
  alternate.name = "alternate-path";
  const auto topology = TopologyBuilder{"minimum-next-hops"}
                            .realNode("dut")
                            .syntheticNode("alpha")
                            .syntheticNode("beta")
                            .syntheticNode("remote")
                            .link("dut", "alpha")
                            .link("dut", "beta")
                            .link("alpha", "remote")
                            .link("beta", "remote", alternate)
                            .prefix("remote", kTarget, nextHopFloor(2))
                            .prefix("remote", kControl)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha", "beta"}, kTimeout));

  lab.setLinkState("alternate-path", /*isUp=*/false);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));

  lab.setLinkState("alternate-path", /*isUp=*/true);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha", "beta"}, kTimeout));
}

TEST(PrefixSelectionE2ETest, AppliesEligibilityAcrossAreasBeforeNextHopFloor) {
  NodeOptions dut;
  dut.areas = {"area-a", "area-b"};
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_best_route_selection() = true;
  };
  NodeOptions alpha;
  alpha.areas = {"area-a"};
  NodeOptions beta;
  beta.areas = {"area-b"};
  LinkOptions linkA;
  linkA.area = "area-a";
  LinkOptions linkB;
  linkB.area = "area-b";
  const auto topology = TopologyBuilder{"cross-area-prefix-eligibility"}
                            .realNode("dut", dut)
                            .syntheticNode("alpha", alpha)
                            .syntheticNode("beta", beta)
                            .link("dut", "alpha", linkA)
                            .link("dut", "beta", linkB)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  auto fromA = preferences(/*path=*/100, /*source=*/10, /*distance=*/0);
  fromA.area = "area-a";
  auto fromB = fromA;
  fromB.area = "area-b";
  fromB.attributes.minNextHops = 2;
  lab.advertisePrefix("alpha", kTarget, fromA);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  lab.advertisePrefix("beta", kTarget, fromB);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));

  fromB.attributes.metrics->path_preference() = 200;
  lab.advertisePrefix("beta", kTarget, fromB);
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
  fromB.attributes.minNextHops = 1;
  lab.advertisePrefix("beta", kTarget, fromB);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
}

TEST(PrefixSelectionE2ETest, AppliesMaximumNextHopFloorAcrossEligibleOrigins) {
  OpenrE2eLab lab{competingOrigins(/*selectByPrefixMetrics=*/true)};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));
  lab.setLinkMetric("beta-link", "beta", 1);
  lab.setLinkMetric("beta-link", "dut", 1);

  lab.advertisePrefix("alpha", kTarget, nextHopFloor(2));
  lab.advertisePrefix("beta", kTarget, nextHopFloor(1));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));

  lab.advertisePrefix("beta", kTarget, nextHopFloor(3));
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
  lab.advertisePrefix("beta", kTarget, nextHopFloor(2));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));

  lab.advertisePrefix("alpha", kTarget, nextHopFloor(1));
  lab.advertisePrefix("beta", kTarget, nextHopFloor(1));
  lab.withdrawPrefix("beta", kTarget, nextHopFloor(1));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

} // namespace
} // namespace openr::e2e
