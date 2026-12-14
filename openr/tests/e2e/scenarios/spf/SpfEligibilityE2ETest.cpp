/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>

#include <gtest/gtest.h>

#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr std::chrono::seconds kTimeout{30};
constexpr char kTarget[] = "2001:db8:100::/64";
constexpr char kControl[] = "2001:db8:200::/64";

LinkOptions
linkOptions(const char* name, int32_t metric = 1) {
  LinkOptions options;
  options.name = name;
  options.metric = metric;
  return options;
}

TEST(SpfEligibilityE2ETest, HardDrainedTransitRemainsReachableAsDestination) {
  const auto topology = TopologyBuilder{"drained-transit"}
                            .realNode("dut")
                            .syntheticNode("alpha")
                            .syntheticNode("beta")
                            .syntheticNode("remote")
                            .link("dut", "alpha")
                            .link("dut", "beta")
                            .link("alpha", "remote")
                            .link("beta", "remote", linkOptions("backup", 10))
                            .prefix("alpha", kControl)
                            .prefix("remote", kTarget)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.setNodeOverload("alpha", /*overloaded=*/true);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));
  EXPECT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));

  lab.setLinkState("backup", /*isUp=*/false);
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.setNodeOverload("alpha", /*overloaded=*/false);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(SpfEligibilityE2ETest, AllHardDrainedOriginsUseShortestReachablePath) {
  const auto topology = TopologyBuilder{"drained-origins"}
                            .realNode("dut")
                            .syntheticNode("alpha")
                            .syntheticNode("beta")
                            .link("dut", "alpha")
                            .link("dut", "beta", linkOptions("longer", 10))
                            .prefix("alpha", kTarget)
                            .prefix("beta", kTarget)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.setNodeOverload("alpha", /*overloaded=*/true);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.setNodeOverload("beta", /*overloaded=*/true);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.setNodeOverload("beta", /*overloaded=*/false);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.setNodeOverload("alpha", /*overloaded=*/false);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(SpfEligibilityE2ETest, RestoredReachabilityReusesRetainedOrigin) {
  const auto topology =
      TopologyBuilder{"unreachable-prefix-origin"}
          .realNode("dut")
          .syntheticNode("alpha")
          .syntheticNode("beta")
          .syntheticNode("preferred")
          .syntheticNode("alternate")
          .link("dut", "alpha")
          .link("dut", "beta")
          .link("alpha", "preferred", linkOptions("preferred-path"))
          .link("beta", "alternate", linkOptions("alternate-path", 20))
          .prefix("preferred", kTarget)
          .prefix("alternate", kTarget)
          .prefix("alpha", kControl)
          .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.setLinkState("preferred-path", /*isUp=*/false);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.withdrawPrefix("alternate", kTarget, PrefixOptions{});
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.setLinkState("preferred-path", /*isUp=*/true);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(SpfEligibilityE2ETest, MatchesEqualCostOriginsAcrossAreaBoundaries) {
  NodeOptions dut;
  dut.areas = {"area-a", "area-b"};
  NodeOptions alpha;
  alpha.areas = {"area-a"};
  NodeOptions beta;
  beta.areas = {"area-b"};
  auto areaALink = linkOptions("link-a");
  areaALink.area = "area-a";
  auto areaBLink = linkOptions("link-b");
  areaBLink.area = "area-b";
  const auto topology = TopologyBuilder{"cross-area-competing-origins"}
                            .realNode("dut", dut)
                            .syntheticNode("alpha", alpha)
                            .syntheticNode("beta", beta)
                            .link("dut", "alpha", areaALink)
                            .link("dut", "beta", areaBLink)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  const PrefixOptions areaA{.area = "area-a"};
  const PrefixOptions areaB{.area = "area-b"};
  lab.advertisePrefix("alpha", kTarget, areaA);
  lab.advertisePrefix("beta", kTarget, areaB);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));

  lab.setLinkMetric("link-b", "dut", 50);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  lab.withdrawPrefix("alpha", kTarget, areaA);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));

  lab.advertisePrefix("alpha", kTarget, areaA);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  lab.setLinkMetric("link-b", "dut", 1);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));
}

TEST(SpfEligibilityE2ETest, RetainsOtherAreaWhenOneOriginAreaWithdraws) {
  NodeOptions areaA;
  areaA.areas = {"area-a"};
  NodeOptions areaB;
  areaB.areas = {"area-b"};
  NodeOptions bothAreas;
  bothAreas.areas = {"area-a", "area-b"};
  LinkOptions linkA;
  linkA.area = "area-a";
  LinkOptions linkB;
  linkB.area = "area-b";
  const auto topology = TopologyBuilder{"same-origin-in-two-areas"}
                            .realNode("dut", bothAreas)
                            .syntheticNode("alpha", areaA)
                            .syntheticNode("beta", areaB)
                            .syntheticNode("remote", bothAreas)
                            .link("dut", "alpha", linkA)
                            .link("dut", "beta", linkB)
                            .link("alpha", "remote", linkA)
                            .link("beta", "remote", linkB)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));

  const PrefixOptions originA{.area = "area-a"};
  const PrefixOptions originB{.area = "area-b"};
  lab.advertisePrefix("remote", kTarget, originA);
  lab.advertisePrefix("remote", kTarget, originB);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));

  lab.withdrawPrefix("remote", kTarget, originA);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.advertisePrefix("remote", kTarget, originA);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));

  lab.withdrawPrefix("remote", kTarget, originB);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  lab.withdrawPrefix("remote", kTarget, originA);
  EXPECT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
}

TEST(SpfEligibilityE2ETest, RecomputesCostWithSurvivingRemoteParallelLink) {
  const auto topology =
      TopologyBuilder{"remote-parallel-links"}
          .realNode("dut")
          .syntheticNode("alpha")
          .syntheticNode("beta")
          .syntheticNode("remote")
          .link("dut", "alpha")
          .link("dut", "beta")
          .link("alpha", "remote", linkOptions("primary"))
          .link("alpha", "remote", linkOptions("parallel", 20))
          .link("beta", "remote", linkOptions("alternate", 10))
          .prefix("remote", kTarget)
          .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("beta", /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.setLinkOverload("primary", "remote", /*overloaded=*/true);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  lab.setLinkState("alternate", /*isUp=*/false);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));

  lab.setLinkState("parallel", /*isUp=*/false);
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
  lab.setLinkOverload("primary", "remote", /*overloaded=*/false);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(SpfEligibilityE2ETest, LocallyOriginatedPrefixSuppressesRemoteNextHop) {
  OpenrE2eLab lab{"dut"};
  lab.addPeer("alpha");
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));

  lab.advertisePrefix("alpha", kTarget);
  lab.advertisePrefix("alpha", kControl);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.advertiseLocalPrefix(kTarget);
  ASSERT_TRUE(
      lab.awaitPeerPrefix("alpha", kTarget, /*isAdvertised=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"alpha"}, kTimeout));

  lab.withdrawLocalPrefix(kTarget);
  ASSERT_TRUE(
      lab.awaitPeerPrefix("alpha", kTarget, /*isAdvertised=*/false, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha"}, kTimeout));
}

TEST(SpfEligibilityE2ETest, RemoteInterfaceDrainChangesOnlyAffectedNextHop) {
  const auto topology = TopologyBuilder{"peer-side-interface-drain"}
                            .realNode("dut")
                            .syntheticNode("alpha")
                            .syntheticNode("beta")
                            .link("dut", "alpha", linkOptions("link-a"))
                            .link("dut", "beta")
                            .prefix("alpha", kTarget)
                            .prefix("beta", kTarget)
                            .prefix("beta", kControl)
                            .build();
  OpenrE2eLab lab{topology};
  lab.start();
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"beta"}, kTimeout));

  lab.setLinkOverload("link-a", "alpha", /*overloaded=*/true);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {"beta"}, kTimeout));
  EXPECT_TRUE(lab.awaitAdjacency("alpha", /*isUp=*/true, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"beta"}, kTimeout));

  lab.setLinkOverload("link-a", "alpha", /*overloaded=*/false);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {"alpha", "beta"}, kTimeout));
}

} // namespace
} // namespace openr::e2e
