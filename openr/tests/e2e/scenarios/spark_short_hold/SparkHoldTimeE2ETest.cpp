/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <string>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/spark_discovery_window/SparkFibObserver.h>
#include <openr/tests/e2e/scenarios/spark_startup_heartbeat/SparkHeartbeatObserver.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
constexpr auto kHold = 12s;
constexpr auto kTimeout = 10s;
constexpr char kSubject[] = "subject";
constexpr char kControl[] = "control";
constexpr char kTarget[] = "2001:db8:87:1::/64";
constexpr char kHealthy[] = "2001:db8:87:2::/64";
constexpr char kMarker[] = "2001:db8:87:3::/64";

class ShortHoldPeer {
 public:
  bool
  pace(thrift::SparkHelloPacket& packet) {
    const std::lock_guard lock(mutex_);
    if (lastSent_) {
      return false;
    }
    if (auto handshake = packet.handshakeMsg()) {
      handshake->holdTime() =
          std::chrono::duration_cast<std::chrono::milliseconds>(kHold).count();
    }
    if (silenceArmed_ && packet.heartbeatMsg()) {
      lastSent_ = SparkTestClock::now();
      ready_.notify_one();
    }
    return true;
  }

  std::optional<SparkTestClock::time_point>
  silenceAfterNextHeartbeat() {
    std::unique_lock lock(mutex_);
    silenceArmed_ = true;
    ready_.wait_for(lock, 12s, [&] { return lastSent_.has_value(); });
    return lastSent_;
  }

  void
  resume() {
    const std::lock_guard lock(mutex_);
    silenceArmed_ = false;
    lastSent_.reset();
  }

 private:
  std::mutex mutex_;
  std::condition_variable ready_;
  bool silenceArmed_{false};
  std::optional<SparkTestClock::time_point> lastSent_;
};

TEST(SparkHoldTimeE2ETest, ShorterPeerHoldControlsCadenceAndExpiry) {
  ShortHoldPeer peer;
  SparkHeartbeatObserver observer{"dut"};
  OpenrE2eLab lab{"dut", [](thrift::OpenrConfig& config) {
                    config.spark_config()->hold_time_s() = 30;
                  }};
  lab.addPeer(
      kSubject,
      {},
      [&](thrift::SparkHelloPacket& packet) { return peer.pace(packet); },
      [&](const auto&, const std::string& bytes) { observer.onPacket(bytes); });
  lab.addPeer(kControl);
  lab.start();
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
  ASSERT_TRUE(lab.awaitNeighborState(kControl, "ESTABLISHED", kTimeout));
  lab.advertisePrefix(kSubject, kTarget);
  lab.advertisePrefix(kControl, kHealthy);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kSubject}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kHealthy, {kControl}, kTimeout));

  /* Skip the startup release heartbeat. Measure three periodic intervals. */
  const auto deadline = SparkTestClock::now() + 25s;
  auto previous = observer.next(deadline);
  while (previous && previous->holdAdjacency) {
    previous = observer.next(deadline);
  }
  ASSERT_TRUE(previous);
  previous = observer.next(deadline);
  ASSERT_TRUE(previous);
  for (int i = 0; i < 3; ++i) {
    const auto current = observer.next(deadline);
    ASSERT_TRUE(current);
    EXPECT_FALSE(current->holdAdjacency);
    EXPECT_LT(previous->sequence, current->sequence);
    const auto gap = current->receivedAt - previous->receivedAt;
    EXPECT_LE(3s, gap);
    EXPECT_LE(gap, 5s);
    previous = current;
  }

  lab.startFibServiceObservation();
  const auto lastSent = peer.silenceAfterNextHeartbeat();
  ASSERT_TRUE(lastSent);
  const auto latest = *lastSent + kHold + 2s;
  auto deletion = nextFibWrite(lab, latest);
  while (deletion && !mentionsPrefix(*deletion, kTarget)) {
    EXPECT_FALSE(mentionsPrefix(*deletion, kHealthy));
    deletion = nextFibWrite(lab, latest);
  }
  ASSERT_TRUE(deletion);
  ASSERT_NO_FATAL_FAILURE(
      expectSparkFibWrite(*deletion, "deleteUnicastRoutes"));
  EXPECT_EQ(1, deletion->prefixes.size());
  EXPECT_LE(*lastSent + kHold - 1s, deletion->completedAt);
  EXPECT_LE(deletion->completedAt, latest);
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, 0ms));
  const auto remaining = std::chrono::floor<std::chrono::milliseconds>(
      latest - SparkTestClock::now());
  ASSERT_GT(remaining, 0ms);
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "", remaining));

  lab.advertisePrefix(kControl, kMarker);
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab,
      kMarker,
      "e2e-dut-2",
      "fe80::202",
      SparkTestClock::now() + kTimeout));
  peer.resume();
  lab.restartPeerDiscovery(kSubject);
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab,
      kTarget,
      "e2e-dut-1",
      "fe80::201",
      SparkTestClock::now() + kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthy, {kControl}, 0ms));
}

} // namespace
} // namespace openr::e2e
