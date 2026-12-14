/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr std::chrono::seconds kTimeout{10};
constexpr std::chrono::seconds kPauseTimeout{60};
constexpr std::chrono::milliseconds kSnapshot{0};
constexpr std::chrono::milliseconds kObservationWindow{250};
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kAlphaLink[] = "alpha-link";
constexpr char kOld[] = "2001:db8:300::/64";
constexpr char kTransient[] = "2001:db8:301::/64";
constexpr char kLatest[] = "2001:db8:302::/64";
constexpr char kControl[] = "2001:db8:303::/64";
constexpr char kAnother[] = "2001:db8:304::/64";
constexpr char kPrimer[] = "2001:db8:305::/64";

Topology
backlogTopology() {
  LinkOptions alphaLink;
  alphaLink.name = kAlphaLink;
  return TopologyBuilder{"fib-backlog"}
      .realNode("dut")
      .syntheticNode(kAlpha)
      .syntheticNode(kBeta)
      .link("dut", kAlpha, alphaLink)
      .link("dut", kBeta)
      .build();
}

class FibBacklogE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    ASSERT_TRUE(lab_.awaitAdjacency(kAlpha, /*isUp=*/true, kTimeout));
    ASSERT_TRUE(lab_.awaitAdjacency(kBeta, /*isUp=*/true, kTimeout));

    lab_.advertisePrefix(kAlpha, kOld);
    lab_.advertisePrefix(kBeta, kControl);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kOld, {kAlpha}, kTimeout));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kTimeout));
    lab_.startFibServiceObservation();
  }

  void
  occupyWaitingReader() {
    /* The first delta can be handed directly to the waiting reader. */
    lab_.advertisePrefix(kBeta, kPrimer);
    ASSERT_TRUE(lab_.awaitComputedRoute(kPrimer, kTimeout));
    EXPECT_TRUE(lab_.awaitRouteAbsent(kPrimer, kSnapshot));
  }

  void
  expectAcceptedCall(
      std::string_view method, std::vector<std::string> expectedPrefixes) {
    const auto call = lab_.awaitFibServiceCall(kTimeout);
    ASSERT_TRUE(call) << "No FibService request for " << method;
    EXPECT_EQ(method, call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    auto actual = call->prefixes;
    std::sort(expectedPrefixes.begin(), expectedPrefixes.end());
    std::sort(actual.begin(), actual.end());
    EXPECT_EQ(expectedPrefixes, actual);
  }

  OpenrE2eLab lab_{backlogTopology()};
};

TEST_F(FibBacklogE2ETest, SupersededAnnouncementDoesNotReachFibService_WB) {
  auto pause = lab_.pauseFibProcessingForTest(kPauseTimeout);
  ASSERT_NO_FATAL_FAILURE(occupyWaitingReader());

  lab_.advertisePrefix(kAlpha, kTransient);
  ASSERT_TRUE(lab_.awaitComputedRoute(kTransient, kTimeout));
  lab_.withdrawPrefix(kAlpha, kTransient);
  ASSERT_TRUE(lab_.awaitComputedRouteAbsent(kTransient, kTimeout));
  lab_.withdrawPrefix(kAlpha, kOld);
  ASSERT_TRUE(lab_.awaitComputedRouteAbsent(kOld, kTimeout));
  lab_.advertisePrefix(kBeta, kLatest);
  ASSERT_TRUE(lab_.awaitComputedRoute(kLatest, kTimeout));

  EXPECT_TRUE(lab_.awaitProgrammedRoute(kOld, {kAlpha}, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kLatest, kSnapshot));
  ASSERT_FALSE(lab_.awaitFibServiceCall(kSnapshot));
  pause.reset();

  ASSERT_NO_FATAL_FAILURE(expectAcceptedCall("addUnicastRoutes", {kPrimer}));
  const auto deletion = lab_.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(deletion);
  EXPECT_EQ("deleteUnicastRoutes", deletion->method);
  EXPECT_EQ(kFibClient, deletion->clientId);
  EXPECT_TRUE(deletion->accepted);
  EXPECT_NE(
      deletion->prefixes.end(),
      std::find(deletion->prefixes.begin(), deletion->prefixes.end(), kOld));
  for (const auto& prefix : deletion->prefixes) {
    EXPECT_TRUE(prefix == kOld || prefix == kTransient) << prefix;
  }
  ASSERT_NO_FATAL_FAILURE(expectAcceptedCall("addUnicastRoutes", {kLatest}));
  EXPECT_FALSE(lab_.awaitFibServiceCall(kObservationWindow));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kLatest, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kOld, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kTransient, kSnapshot));
}

TEST_F(FibBacklogE2ETest, ReannouncementSupersedesPendingWithdrawal_WB) {
  auto pause = lab_.pauseFibProcessingForTest(kPauseTimeout);
  ASSERT_NO_FATAL_FAILURE(occupyWaitingReader());

  lab_.withdrawPrefix(kAlpha, kOld);
  ASSERT_TRUE(lab_.awaitComputedRouteAbsent(kOld, kTimeout));
  lab_.advertisePrefix(kBeta, kOld);
  ASSERT_TRUE(lab_.awaitComputedRoute(kOld, kTimeout));
  lab_.advertisePrefix(kAlpha, kLatest);
  ASSERT_TRUE(lab_.awaitComputedRoute(kLatest, kTimeout));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kOld, {kAlpha}, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kLatest, kSnapshot));
  ASSERT_FALSE(lab_.awaitFibServiceCall(kSnapshot));
  pause.reset();

  ASSERT_NO_FATAL_FAILURE(expectAcceptedCall("addUnicastRoutes", {kPrimer}));
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedCall("addUnicastRoutes", {kOld, kLatest}));
  EXPECT_FALSE(lab_.awaitFibServiceCall(kObservationWindow));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kOld, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kLatest, {kAlpha}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
}

TEST_F(FibBacklogE2ETest, MergesIndependentChangesWithOneFinalNextHopSet_WB) {
  auto pause = lab_.pauseFibProcessingForTest(kPauseTimeout);
  ASSERT_NO_FATAL_FAILURE(occupyWaitingReader());

  lab_.advertisePrefix(kAlpha, kLatest);
  ASSERT_TRUE(lab_.awaitComputedRoute(kLatest, kTimeout));
  lab_.advertisePrefix(kBeta, kAnother);
  ASSERT_TRUE(lab_.awaitComputedRoute(kAnother, kTimeout));
  lab_.withdrawPrefix(kAlpha, kLatest);
  ASSERT_TRUE(lab_.awaitComputedRouteAbsent(kLatest, kTimeout));
  lab_.advertisePrefix(kBeta, kLatest);
  ASSERT_TRUE(lab_.awaitComputedRoute(kLatest, kTimeout));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kLatest, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kAnother, kSnapshot));
  ASSERT_FALSE(lab_.awaitFibServiceCall(kSnapshot));
  pause.reset();

  ASSERT_NO_FATAL_FAILURE(expectAcceptedCall("addUnicastRoutes", {kPrimer}));
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedCall("addUnicastRoutes", {kLatest, kAnother}));
  EXPECT_FALSE(lab_.awaitFibServiceCall(kObservationWindow));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kLatest, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kAnother, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kOld, {kAlpha}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
}

TEST_F(FibBacklogE2ETest, RecoveredCarrierDoesNotReplayStaleDelete_WB) {
  auto pause = lab_.pauseFibProcessingForTest(kPauseTimeout);
  ASSERT_NO_FATAL_FAILURE(occupyWaitingReader());

  lab_.setLinkState(kAlphaLink, /*isUp=*/false);
  ASSERT_TRUE(lab_.awaitAdjacency(kAlpha, /*isUp=*/false, kTimeout));
  ASSERT_TRUE(lab_.awaitComputedRouteAbsent(kOld, kTimeout));
  lab_.setLinkState(kAlphaLink, /*isUp=*/true);
  ASSERT_TRUE(lab_.awaitAdjacency(kAlpha, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab_.awaitComputedRoute(kOld, kTimeout));
  lab_.advertisePrefix(kBeta, kLatest);
  ASSERT_TRUE(lab_.awaitComputedRoute(kLatest, kTimeout));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kOld, {kAlpha}, kSnapshot));
  ASSERT_FALSE(lab_.awaitFibServiceCall(kSnapshot));
  pause.reset();

  ASSERT_NO_FATAL_FAILURE(expectAcceptedCall("addUnicastRoutes", {kPrimer}));
  const auto call = lab_.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(call);
  EXPECT_EQ("addUnicastRoutes", call->method);
  EXPECT_TRUE(call->accepted);
  EXPECT_NE(
      call->prefixes.end(),
      std::find(call->prefixes.begin(), call->prefixes.end(), kLatest));
  EXPECT_FALSE(lab_.awaitFibServiceCall(kObservationWindow));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kOld, {kAlpha}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kLatest, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
}

} // namespace
} // namespace openr::e2e
