/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/spark_discovery_window/SparkFibObserver.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
constexpr auto kTimeout = 8s;
constexpr auto kShortGrace = 15s;
constexpr char kSubject[] = "subject";
constexpr char kControl[] = "control";
constexpr char kTarget[] = "2001:db8:77:1::/64";
constexpr char kHealthy[] = "2001:db8:77:2::/64";
constexpr char kMarker[] = "2001:db8:77:3::/64";

class SparkGraceBoundariesE2ETest : public testing::Test {
 protected:
  void
  arrange(std::chrono::milliseconds peerGrace) {
    lab_.addPeer(kSubject, {}, [peerGrace](thrift::SparkHelloPacket& packet) {
      if (auto handshake = packet.handshakeMsg()) {
        handshake->holdTime() = 12'000;
        handshake->gracefulRestartTime() = peerGrace.count();
      }
      return true;
    });
    lab_.addPeer(kControl);
    lab_.start();
    ASSERT_TRUE(lab_.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
    ASSERT_TRUE(lab_.awaitNeighborState(kControl, "ESTABLISHED", kTimeout));
    lab_.advertisePrefix(kSubject, kTarget);
    lab_.advertisePrefix(kControl, kHealthy);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kSubject}, kTimeout));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kHealthy, {kControl}, kTimeout));
    lab_.startFibServiceObservation();
    lab_.beginPeerGracefulRestart(kSubject);
    ASSERT_TRUE(lab_.awaitNeighborState(kSubject, "RESTART", 25s));
    restartSeenAt_ = SparkTestClock::now();
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kSubject}, 0ms));
  }

  void
  expectRetainedUntil(SparkTestClock::time_point deadline) {
    while (const auto call = nextFibWrite(lab_, deadline)) {
      EXPECT_FALSE(mentionsPrefix(*call, kTarget));
      EXPECT_FALSE(mentionsPrefix(*call, kHealthy));
    }
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kSubject}, 0ms));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kHealthy, {kControl}, 0ms));
  }

  void
  expectDeleteBetween(
      SparkTestClock::time_point earliest, SparkTestClock::time_point latest) {
    while (const auto call = nextFibWrite(lab_, latest)) {
      EXPECT_FALSE(mentionsPrefix(*call, kHealthy));
      if (mentionsPrefix(*call, kTarget)) {
        expectSparkFibWrite(*call, "deleteUnicastRoutes");
        EXPECT_EQ(1, call->prefixes.size());
        EXPECT_LE(earliest, call->completedAt);
        EXPECT_LE(call->completedAt, latest);
        EXPECT_TRUE(lab_.awaitRouteAbsent(kTarget, 0ms));
        return;
      }
    }
    FAIL() << "Missing subject route delete in the expected window";
  }

  void
  expectRecovery() {
    ASSERT_TRUE(lab_.awaitNeighborState(kSubject, "", kTimeout));
    lab_.advertisePrefix(kControl, kMarker);
    ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
        lab_,
        kMarker,
        "e2e-dut-2",
        "fe80::202",
        SparkTestClock::now() + kTimeout));
    lab_.setLinkUp(kSubject, /*isUp=*/true);
    lab_.resumePeerSpark(kSubject);
    ASSERT_TRUE(lab_.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
    ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
        lab_,
        kTarget,
        "e2e-dut-1",
        "fe80::201",
        SparkTestClock::now() + kTimeout));
    EXPECT_TRUE(lab_.awaitProgrammedRoute(kHealthy, {kControl}, 0ms));
  }

  OpenrE2eLab lab_{"dut", [](thrift::OpenrConfig& config) {
                     config.spark_config()->hold_time_s() = 30;
                     config.spark_config()->graceful_restart_time_s() = 40;
                   }};
  SparkTestClock::time_point restartSeenAt_{};
};

TEST_F(SparkGraceBoundariesE2ETest, CarrierLossTearsDownRestartingPeer) {
  ASSERT_NO_FATAL_FAILURE(arrange(30s));
  ASSERT_NO_FATAL_FAILURE(expectRetainedUntil(restartSeenAt_ + 2s));
  ASSERT_TRUE(lab_.awaitNeighborState(kSubject, "RESTART", 0ms));
  const auto carrierDown = SparkTestClock::now();
  lab_.setLinkUp(kSubject, /*isUp=*/false);
  ASSERT_NO_FATAL_FAILURE(expectDeleteBetween(carrierDown, carrierDown + 5s));
  ASSERT_NO_FATAL_FAILURE(expectRecovery());
}

TEST_F(SparkGraceBoundariesE2ETest, ShorterPeerGraceControlsExpiry) {
  ASSERT_NO_FATAL_FAILURE(arrange(kShortGrace));
  const auto earliest = restartSeenAt_ + kShortGrace - 2s;
  ASSERT_NO_FATAL_FAILURE(expectRetainedUntil(earliest));
  ASSERT_NO_FATAL_FAILURE(
      expectDeleteBetween(earliest, restartSeenAt_ + kShortGrace + 3s));
  ASSERT_NO_FATAL_FAILURE(expectRecovery());
}

} // namespace
} // namespace openr::e2e
