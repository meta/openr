/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <atomic>
#include <chrono>
#include <cstdint>
#include <map>
#include <utility>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/spark_discovery_window/SparkFibObserver.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Event = thrift::InitializationEvent;
constexpr auto kMin = 3s;
constexpr auto kMax = 15s;
constexpr char kEarly[] = "early";
constexpr char kLate[] = "late";
constexpr char kFirst[] = "2001:db8:75:1::/64";
constexpr char kSecond[] = "2001:db8:75:2::/64";
constexpr char kMarker[] = "2001:db8:75:3::/64";

TEST(SparkDiscoveryWindowE2ETest, TrackedPeerCompletesDiscoveryBeforeMaximum) {
  std::atomic<bool> released{false};
  OpenrE2eLab lab{"dut", [](thrift::OpenrConfig& config) {
                    config.spark_config()->min_neighbor_discovery_interval_s() =
                        kMin.count();
                    config.spark_config()->max_neighbor_discovery_interval_s() =
                        kMax.count();
                  }};
  lab.addPeer(kEarly);
  lab.addPeer(kLate, {}, [&](thrift::SparkHelloPacket& packet) {
    if (released.load()) {
      return true;
    }
    if (auto hello = packet.helloMsg()) {
      hello->neighborInfos()->clear();
    }
    return !packet.handshakeMsg().has_value();
  });
  lab.startFibServiceObservation();
  const auto startup = SparkTestClock::now();
  lab.start();
  ASSERT_TRUE(lab.awaitNeighborState(kLate, "WARM", 5s));
  const auto tracked = SparkTestClock::now();
  ASSERT_TRUE(lab.awaitNeighborState(kEarly, "ESTABLISHED", 5s));
  lab.advertisePrefix(kEarly, kFirst);
  lab.advertisePrefix(kLate, kSecond);

  folly::EventBase evb;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", lab.controlPort());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(3000);
  apache::thrift::Client<thrift::OpenrCtrl> ctrl{std::move(channel)};
  auto readEvents = [&] {
    std::map<Event, std::int64_t> events;
    ctrl.sync_getInitializationEvents(events);
    return events;
  };

  /* WARM bounds the start of the discovery timers from above. */
  ASSERT_FALSE(nextFibWrite(lab, tracked + kMin + 1s));
  ASSERT_TRUE(lab.awaitNeighborState(kLate, "WARM", 0ms));
  ASSERT_FALSE(readEvents().contains(Event::NEIGHBOR_DISCOVERED));
  ASSERT_LT(SparkTestClock::now(), startup + kMax - 3s);
  released.store(true);
  const auto firstSync = nextFibWrite(lab, startup + kMax - 1s);
  ASSERT_TRUE(firstSync);
  ASSERT_TRUE(lab.awaitNeighborState(kLate, "ESTABLISHED", 0ms));
  ASSERT_NO_FATAL_FAILURE(expectSparkFibWrite(*firstSync, "syncFib"));
  ASSERT_THAT(
      firstSync->prefixes, testing::UnorderedElementsAre(kFirst, kSecond));
  ASSERT_EQ(2, firstSync->routes.size());
  ASSERT_NO_FATAL_FAILURE(
      expectSparkNextHop(*firstSync, kFirst, "e2e-dut-1", "fe80::201"));
  ASSERT_NO_FATAL_FAILURE(
      expectSparkNextHop(*firstSync, kSecond, "e2e-dut-2", "fe80::202"));
  const auto events = readEvents();
  ASSERT_TRUE(events.contains(Event::NEIGHBOR_DISCOVERED));

  ASSERT_FALSE(nextFibWrite(lab, tracked + kMax + 1s));
  lab.advertisePrefix(kEarly, kMarker);
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab, kMarker, "e2e-dut-1", "fe80::201", SparkTestClock::now() + 5s));
  EXPECT_EQ(
      events.at(Event::NEIGHBOR_DISCOVERED),
      readEvents().at(Event::NEIGHBOR_DISCOVERED));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kFirst, {kEarly}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kSecond, {kLate}, 0ms));
}

} // namespace
} // namespace openr::e2e
