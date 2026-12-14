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

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using Clock = std::chrono::steady_clock;
constexpr auto kConvergenceTimeout = std::chrono::seconds{20};
constexpr auto kRestartHelloTimeout = std::chrono::seconds{25};
constexpr auto kGracefulRestartHold = std::chrono::seconds{22};
constexpr auto kHeartbeatHold = std::chrono::seconds{18};
constexpr auto kRetentionWindow = std::chrono::seconds{2};
constexpr auto kGracefulRecoveryTimeout = std::chrono::seconds{7};
constexpr auto kSnapshot = std::chrono::milliseconds{0};
constexpr auto kOpenrFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kPeer[] = "spine";
constexpr char kPrefix[] = "2001:db8:90::/64";

Topology
makeTopology() {
  NodeOptions dut;
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    /* The synthetic peer sends heartbeats every 10s. */
    config.spark_config()->hold_time_s() = kHeartbeatHold.count();
    config.spark_config()->graceful_restart_time_s() =
        kGracefulRestartHold.count();
  };
  return TopologyBuilder{"spark-restart"}
      .realNode("dut", dut)
      .syntheticNode(kPeer)
      .link("dut", kPeer)
      .build();
}

std::optional<OpenrE2eLab::FibServiceCall>
awaitPrefixDelete(OpenrE2eLab& lab, std::chrono::milliseconds timeout) {
  const auto deadline = Clock::now() + timeout;
  for (;;) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= std::chrono::milliseconds::zero()) {
      return std::nullopt;
    }
    auto call = lab.awaitFibServiceCall(remaining);
    if (!call) {
      return std::nullopt;
    }
    if (call->clientId == kOpenrFibClient &&
        call->method == "deleteUnicastRoutes" &&
        std::find(call->prefixes.begin(), call->prefixes.end(), kPrefix) !=
            call->prefixes.end()) {
      return call;
    }
  }
}

class SparkRestartE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    ASSERT_TRUE(
        lab_.awaitNeighborState(kPeer, "ESTABLISHED", kConvergenceTimeout));
    lab_.advertisePrefix(kPeer, kPrefix);
    ASSERT_TRUE(
        lab_.awaitProgrammedRoute(kPrefix, {kPeer}, kConvergenceTimeout));
    lab_.startFibServiceObservation();
  }

  void
  expectRestartAndRouteRetention() {
    lab_.beginPeerGracefulRestart(kPeer);
    /* The steady-state peer Hello interval is 20s. */
    ASSERT_TRUE(
        lab_.awaitNeighborState(kPeer, "RESTART", kRestartHelloTimeout));
    ASSERT_FALSE(awaitPrefixDelete(lab_, kRetentionWindow));
    ASSERT_TRUE(
        lab_.awaitNeighborState(kPeer, "RESTART", std::chrono::seconds{1}));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kPrefix, {kPeer}, kSnapshot));
  }

  OpenrE2eLab lab_{makeTopology()};
};

TEST_F(SparkRestartE2ETest, PeerReturnsWithinGraceAndKeepsRoute) {
  ASSERT_NO_FATAL_FAILURE(expectRestartAndRouteRetention());

  lab_.resumePeerSpark(kPeer);
  ASSERT_TRUE(
      lab_.awaitNeighborState(kPeer, "ESTABLISHED", kGracefulRecoveryTimeout));
  EXPECT_FALSE(awaitPrefixDelete(lab_, kRetentionWindow));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kPrefix, {kPeer}, kSnapshot));
}

TEST_F(SparkRestartE2ETest, GraceExpiresAndRouteWithdrawsUntilPeerReturns) {
  ASSERT_NO_FATAL_FAILURE(expectRestartAndRouteRetention());

  constexpr auto kExpiryTimeout =
      kGracefulRestartHold + std::chrono::seconds{5};
  ASSERT_TRUE(lab_.awaitNeighborState(kPeer, "", kExpiryTimeout));
  const auto deletion = awaitPrefixDelete(lab_, kConvergenceTimeout);
  ASSERT_TRUE(deletion);
  EXPECT_TRUE(deletion->accepted);
  ASSERT_TRUE(lab_.awaitRouteAbsent(kPrefix, kConvergenceTimeout));

  lab_.resumePeerSpark(kPeer);
  ASSERT_TRUE(
      lab_.awaitNeighborState(kPeer, "ESTABLISHED", kConvergenceTimeout));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kPrefix, {kPeer}, kConvergenceTimeout));
}

} // namespace
} // namespace openr::e2e
