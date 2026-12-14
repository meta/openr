/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr char kDut[] = "dut";
constexpr char kCampus[] = "campus";
constexpr char kFabric[] = "fabric";
constexpr char kDefault[] = "0";
constexpr char kControlPrefix[] = "2001:db8:51::1/128";
constexpr std::chrono::seconds kConvergenceTimeout{30};
// The lab sends DUT hellos at one-second intervals after fast initialization.
constexpr std::chrono::seconds kRejectionWindow{5};

thrift::AreaConfig
areaPolicy(
    std::string area,
    std::vector<std::string> interfaces,
    std::vector<std::string> neighbors,
    std::vector<std::string> excludedInterfaces = {}) {
  thrift::AreaConfig policy;
  policy.area_id() = std::move(area);
  policy.include_interface_regexes() = std::move(interfaces);
  policy.neighbor_regexes() = std::move(neighbors);
  policy.exclude_interface_regexes() = std::move(excludedInterfaces);
  return policy;
}

NodeOptions
peerIn(std::string area) {
  NodeOptions options;
  options.areas = {std::move(area)};
  return options;
}

NodeOptions
routerWith(
    std::vector<std::string> topologyAreas,
    std::vector<thrift::AreaConfig> policies) {
  NodeOptions options;
  options.areas = std::move(topologyAreas);
  /*
   * The topology requires equal area IDs at both ends of each link. Set the
   * topology ID to the area the peer advertises on the wire. The DUT uses
   * these explicit policies to select its local area from the received hello.
   */
  options.customizeConfig =
      [policies = std::move(policies)](thrift::OpenrConfig& config) {
        config.areas() = policies;
      };
  return options;
}

LinkOptions
wireLink(std::string dutInterface, std::string peerArea) {
  LinkOptions link;
  link.area = std::move(peerArea);
  link.first.interfaceName = std::move(dutInterface);
  return link;
}

void
expectNoAdjacency(OpenrE2eLab& lab, const std::string& peer) {
  SCOPED_TRACE(peer);
  // Waiting for "down" alone could succeed on the first snapshot.
  EXPECT_FALSE(lab.awaitAdjacency(peer, /*isUp=*/true, kRejectionWindow))
      << "Unexpected established adjacency during the observation window";
  EXPECT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/false, kConvergenceTimeout))
      << "No successful down-state check after the observation window";
}

TEST(SparkAdmissionE2ETest, NeighborRegexFiltersPeersOnSameInterface) {
  constexpr char kAdmitted[] = "edge-12";
  constexpr char kRejected[] = "edge-12-backup";
  SegmentOptions lan;
  lan.area = kCampus;
  const auto topology =
      TopologyBuilder{"spark-peer-name-filter"}
          .realNode(
              kDut,
              routerWith(
                  {kCampus},
                  {areaPolicy(kCampus, {"if_dut_lan"}, {"edge-[0-9]+"})}))
          .syntheticNode(kAdmitted, peerIn(kCampus))
          .syntheticNode(kRejected, peerIn(kCampus))
          .sharedSegment("lan", {kDut, kAdmitted, kRejected}, lan)
          .build();
  OpenrE2eLab lab{topology};
  lab.start();

  ASSERT_TRUE(
      lab.awaitAdjacency(kAdmitted, /*isUp=*/true, kConvergenceTimeout));
  expectNoAdjacency(lab, kRejected);

  lab.advertiseLocalPrefix(kControlPrefix);
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kAdmitted, kControlPrefix, /*isAdvertised=*/true, kConvergenceTimeout));
}

TEST(SparkAdmissionE2ETest, InterfaceAndNeighborMustMatchOneArea) {
  constexpr char kCampusPeer[] = "edge-campus";
  constexpr char kFabricPeer[] = "core-fabric";
  constexpr char kSplitMatch[] = "edge-fabric";
  // A default-area handshake can establish if either named area is selected.
  const auto topology =
      TopologyBuilder{"spark-split-area-match"}
          .realNode(
              kDut,
              routerWith(
                  {kCampus, kFabric, kDefault},
                  {areaPolicy(kCampus, {"campus-.*"}, {"edge-.*"}),
                   areaPolicy(kFabric, {"fabric-.*"}, {"core-.*"})}))
          .syntheticNode(kCampusPeer, peerIn(kCampus))
          .syntheticNode(kFabricPeer, peerIn(kFabric))
          .syntheticNode(kSplitMatch, peerIn(kDefault))
          .link(kDut, kCampusPeer, wireLink("campus-1", kCampus))
          .link(kDut, kFabricPeer, wireLink("fabric-1", kFabric))
          .link(kDut, kSplitMatch, wireLink("fabric-2", kDefault))
          .build();
  OpenrE2eLab lab{topology};
  lab.start();

  ASSERT_TRUE(
      lab.awaitAdjacency(kCampusPeer, /*isUp=*/true, kConvergenceTimeout));
  ASSERT_TRUE(
      lab.awaitAdjacency(kFabricPeer, /*isUp=*/true, kConvergenceTimeout));
  expectNoAdjacency(lab, kSplitMatch);
  EXPECT_TRUE(
      lab.awaitAdjacency(kCampusPeer, /*isUp=*/true, kConvergenceTimeout));
  EXPECT_TRUE(
      lab.awaitAdjacency(kFabricPeer, /*isUp=*/true, kConvergenceTimeout));
}

TEST(SparkAdmissionE2ETest, InterfaceExclusionOverridesInclusion) {
  constexpr char kAllowed[] = "edge-open";
  constexpr char kExcluded[] = "edge-blocked";
  const auto topology =
      TopologyBuilder{"spark-interface-exclude"}
          .realNode(
              kDut,
              routerWith(
                  {kCampus},
                  {areaPolicy(
                      kCampus,
                      {"uplink-.*"},
                      {"edge-.*"},
                      {"uplink-blocked"})}))
          .syntheticNode(kAllowed, peerIn(kCampus))
          .syntheticNode(kExcluded, peerIn(kCampus))
          .link(kDut, kAllowed, wireLink("uplink-open", kCampus))
          .link(kDut, kExcluded, wireLink("uplink-blocked", kCampus))
          .build();
  OpenrE2eLab lab{topology};
  lab.start();

  ASSERT_TRUE(lab.awaitAdjacency(kAllowed, /*isUp=*/true, kConvergenceTimeout));
  expectNoAdjacency(lab, kExcluded);
  EXPECT_TRUE(lab.awaitAdjacency(kAllowed, /*isUp=*/true, kConvergenceTimeout));
}

TEST(SparkAdmissionE2ETest, EmptyNeighborRegexAllowsNamesOnIncludedInterface) {
  constexpr char kFirst[] = "leaf-5";
  constexpr char kSecond[] = "rr-west";
  SegmentOptions lan;
  lan.area = kCampus;
  const auto topology =
      TopologyBuilder{"spark-empty-neighbor-regex"}
          .realNode(
              kDut,
              routerWith({kCampus}, {areaPolicy(kCampus, {"if_dut_lan"}, {})}))
          .syntheticNode(kFirst, peerIn(kCampus))
          .syntheticNode(kSecond, peerIn(kCampus))
          .sharedSegment("lan", {kDut, kFirst, kSecond}, lan)
          .build();
  OpenrE2eLab lab{topology};
  lab.start();

  ASSERT_TRUE(lab.awaitAdjacency(kFirst, /*isUp=*/true, kConvergenceTimeout));
  EXPECT_TRUE(lab.awaitAdjacency(kSecond, /*isUp=*/true, kConvergenceTimeout));
}

TEST(SparkAdmissionE2ETest, OverlapSelectsLexicallyLowestMatchingArea) {
  constexpr char kLower[] = "area-10";
  constexpr char kHigher[] = "area-2";
  constexpr char kMatching[] = "overlap-lower";
  constexpr char kMismatching[] = "overlap-higher";
  constexpr char kHigherOnly[] = "higher-only";
  constexpr char kLowerPrefix[] = "2001:db8:10::/64";
  constexpr char kHigherPrefix[] = "2001:db8:2::/64";
  const auto topology =
      TopologyBuilder{"spark-overlapping-areas"}
          .realNode(
              kDut,
              routerWith(
                  {kHigher, kLower},
                  {areaPolicy(kHigher, {"edge-.*"}, {".*"}),
                   areaPolicy(kLower, {"edge-.*"}, {"overlap-.*"})}))
          .syntheticNode(kMatching, peerIn(kLower))
          .syntheticNode(kMismatching, peerIn(kHigher))
          .syntheticNode(kHigherOnly, peerIn(kHigher))
          .link(kDut, kMatching, wireLink("edge-1", kLower))
          .link(kDut, kMismatching, wireLink("edge-2", kHigher))
          .link(kDut, kHigherOnly, wireLink("edge-3", kHigher))
          .prefix(kMatching, kLowerPrefix)
          .prefix(kHigherOnly, kHigherPrefix)
          .build();
  OpenrE2eLab lab{topology};
  lab.start();

  ASSERT_TRUE(
      lab.awaitAdjacency(kMatching, /*isUp=*/true, kConvergenceTimeout));
  ASSERT_TRUE(
      lab.awaitAdjacency(kHigherOnly, /*isUp=*/true, kConvergenceTimeout));
  expectNoAdjacency(lab, kMismatching);
  EXPECT_TRUE(
      lab.awaitProgrammedRoute(kLowerPrefix, {kMatching}, kConvergenceTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(
      kHigherPrefix, {kHigherOnly}, kConvergenceTimeout));
}

struct HandshakeCase {
  const char* name;
  const char* dutArea;
  const char* wireArea;
  bool establishes;
};

class SparkAreaHandshakeE2ETest
    : public ::testing::TestWithParam<HandshakeCase> {};

TEST_P(SparkAreaHandshakeE2ETest, AdjacencyMatchesAreaCompatibility) {
  const auto& test = GetParam();
  constexpr char kCandidate[] = "candidate";
  constexpr char kControl[] = "matched-control";
  const auto topology =
      TopologyBuilder{"spark-area-handshake"}
          .realNode(
              kDut,
              routerWith(
                  {test.dutArea, test.wireArea},
                  {areaPolicy(test.dutArea, {"uplink-.*"}, {".*"})}))
          .syntheticNode(kCandidate, peerIn(test.wireArea))
          .syntheticNode(kControl, peerIn(test.dutArea))
          .link(kDut, kCandidate, wireLink("uplink-candidate", test.wireArea))
          .link(kDut, kControl, wireLink("uplink-control", test.dutArea))
          .build();
  OpenrE2eLab lab{topology};
  lab.start();

  ASSERT_TRUE(lab.awaitAdjacency(kControl, /*isUp=*/true, kConvergenceTimeout));
  if (test.establishes) {
    EXPECT_TRUE(
        lab.awaitAdjacency(kCandidate, /*isUp=*/true, kConvergenceTimeout));
    return;
  }

  expectNoAdjacency(lab, kCandidate);
  lab.advertiseLocalPrefix(kControlPrefix);
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kControl, kControlPrefix, /*isAdvertised=*/true, kConvergenceTimeout));
}

INSTANTIATE_TEST_SUITE_P(
    HandshakeAreas,
    SparkAreaHandshakeE2ETest,
    ::testing::Values(
        HandshakeCase{"NamedDutDefaultPeer", kCampus, kDefault, true},
        HandshakeCase{"DefaultDutNamedPeer", kDefault, kCampus, true},
        HandshakeCase{"DifferentNamedAreas", kCampus, kFabric, false}),
    [](const ::testing::TestParamInfo<HandshakeCase>& info) {
      return info.param.name;
    });

} // namespace
} // namespace openr::e2e
