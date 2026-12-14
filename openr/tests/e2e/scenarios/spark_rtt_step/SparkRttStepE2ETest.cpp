/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/spark_discovery_window/SparkFibObserver.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
constexpr auto kTimeout = 8s;
constexpr auto kStepTimeout = 65s;
constexpr char kDynamic[] = "dynamic";
constexpr char kStatic[] = "static";
constexpr char kObserver[] = "observer";
constexpr char kDynamicIf[] = "e2e-dut-1";
constexpr char kStaticIf[] = "e2e-dut-2";
constexpr char kObserverIf[] = "e2e-dut-3";
constexpr char kTarget[] = "2001:db8:85:1::/64";
constexpr char kHealthy[] = "2001:db8:85:2::/64";
constexpr char kMarker[] = "2001:db8:85:3::/64";
constexpr std::int64_t kSmallRtt = 80'000;
constexpr std::int64_t kLargeRtt = 350'000;
constexpr std::int64_t kStaticStepRtt = 600'000;
constexpr int kIncrement = 7;
constexpr int kStaticMetric = 2000;

void
configure(thrift::OpenrConfig& config) {
  auto link = config.link_monitor_config();
  link->use_rtt_metric() = true;
  thrift::InterfaceMetricStatic staticMetric;
  /* Keep the unaffected observer route independent of mock-wire RTT jitter. */
  staticMetric.interface_regexes() = {kStaticIf, kObserverIf};
  staticMetric.metric() = kStaticMetric;
  link->static_interface_metrics() = {std::move(staticMetric)};
  auto detector = config.spark_config()->step_detector_conf();
  detector->fast_window_size() = 1;
  detector->slow_window_size() = 3;
  detector->lower_threshold() = 15;
  detector->upper_threshold() = 25;
  detector->ads_threshold() = 40'000;
}

OpenrE2eLab::SparkEgressPacer
rttPacer(const std::atomic<std::int64_t>& rttUs) {
  return [&rttUs,
          sampleSent = false](thrift::SparkHelloPacket& packet) mutable {
    /* Spark can establish from WARM before the first reflected Hello. */
    if (packet.handshakeMsg().has_value()) {
      return sampleSent;
    }
    auto hello = packet.helloMsg();
    if (!hello) {
      return true;
    }
    const auto reflection = hello->neighborInfos()->find("dut");
    if (reflection == hello->neighborInfos()->end() ||
        *reflection->second.lastNbrMsgSentTsInUs() == 0) {
      return true;
    }
    /* Use a virtual processing interval to hold the RTT sample steady. */
    const auto sentAt = std::chrono::duration_cast<std::chrono::microseconds>(
                            std::chrono::system_clock::now().time_since_epoch())
                            .count();
    hello->sentTsInUs() = sentAt;
    const auto receivedAt = sentAt - 1'000'000;
    reflection->second.lastMyMsgRcvdTsInUs() = receivedAt;
    reflection->second.lastNbrMsgSentTsInUs() = receivedAt - rttUs.load();
    sampleSent = true;
    return true;
  };
}

std::shared_ptr<FakeKvStoreHandler>
makeAdjacencyObserver() {
  const auto reverse = createThriftAdjacency(
      "dut",
      "e2e-peer-3",
      "fe80::103",
      "0.0.0.0",
      /*metric=*/1,
      /*adjLabel=*/10303,
      /*isOverloaded=*/false,
      /*rtt=*/0,
      /*timestamp=*/0,
      /*weight=*/1,
      "e2e-dut-3");
  const auto database = createAdjDb(
      kObserver, {reverse}, /*nodeLabel=*/50303, /*overLoadBit=*/false, "0");
  apache::thrift::CompactSerializer serializer;
  thrift::KeyVals keys;
  keys.emplace(
      "adj:observer",
      createThriftValue(1, kObserver, writeThriftObjStr(database, serializer)));
  return std::make_shared<FakeKvStoreHandler>(kObserver, std::move(keys));
}

template <typename Check>
bool
awaitSnapshot(Check check, SparkTestClock::time_point deadline) {
  folly::EventBase timer;
  auto tick = folly::AsyncTimeout::make(
      timer, [&]() noexcept { timer.terminateLoopSoon(); });
  do {
    if (check()) {
      return true;
    }
    tick->scheduleTimeout(50ms);
    timer.loopForever();
  } while (SparkTestClock::now() < deadline);
  return false;
}

std::optional<thrift::Adjacency>
readAdjacency(const FakeKvStoreHandler& observer, const char* peer) {
  const auto keys = observer.getKvStore();
  const auto value = keys.find("adj:dut");
  if (value == keys.end() || !value->second.value()) {
    return std::nullopt;
  }
  const auto db =
      apache::thrift::CompactSerializer::deserialize<thrift::AdjacencyDatabase>(
          *value->second.value());
  const auto adjacency =
      std::ranges::find_if(*db.adjacencies(), [&](const auto& adj) {
        return *adj.otherNodeName() == peer;
      });
  return adjacency == db.adjacencies()->end() ? std::nullopt
                                              : std::optional{*adjacency};
}

bool
nearRtt(std::int64_t expected, std::int64_t actual) {
  /* Spark rounds to milliseconds. Allow mock-wire scheduling jitter. */
  return actual >= expected - 1000 && actual <= expected + 50'000;
}

void
expectDynamicMetric(
    const FakeKvStoreHandler& observer,
    std::int64_t rttUs,
    SparkTestClock::time_point deadline) {
  std::optional<thrift::Adjacency> adjacency;
  ASSERT_TRUE(awaitSnapshot(
      [&] {
        adjacency = readAdjacency(observer, kDynamic);
        return adjacency && nearRtt(rttUs, *adjacency->rtt()) &&
            *adjacency->metric() == *adjacency->rtt() / 100 + kIncrement;
      },
      deadline))
      << "Expected the received adjacency to carry RTT " << rttUs
      << " and its exact metric plus " << kIncrement;
  EXPECT_EQ(kDynamicIf, *adjacency->ifName());
}

TEST(SparkRttStepE2ETest, DynamicRttMovesRouteAndStaticMetricIgnoresStep) {
  std::atomic<std::int64_t> dynamicRtt{kSmallRtt};
  std::atomic<std::int64_t> staticRtt{kSmallRtt};
  auto observer = makeAdjacencyObserver();
  OpenrE2eLab lab{"dut", configure};
  lab.addPeer(kDynamic, {}, rttPacer(dynamicRtt));
  lab.addPeer(kStatic, {}, rttPacer(staticRtt));
  lab.addPeer(kObserver, observer);
  lab.start();
  ASSERT_TRUE(lab.awaitNeighborState(kDynamic, "ESTABLISHED", kTimeout));
  ASSERT_TRUE(lab.awaitNeighborState(kStatic, "ESTABLISHED", kTimeout));
  ASSERT_TRUE(lab.awaitNeighborState(kObserver, "ESTABLISHED", kTimeout));

  folly::EventBase evb;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", lab.controlPort());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(3000);
  apache::thrift::Client<thrift::OpenrCtrl> ctrl{std::move(channel)};
  ctrl.sync_setInterfaceMetricIncrement(kDynamicIf, kIncrement);
  lab.advertisePrefix(kStatic, kTarget);
  lab.advertisePrefix(kDynamic, kTarget);
  lab.advertisePrefix(kObserver, kHealthy);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kDynamic}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kHealthy, {kObserver}, kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectDynamicMetric(
      *observer, kSmallRtt, SparkTestClock::now() + kTimeout));
  const auto staticBaseline = readAdjacency(*observer, kStatic);
  ASSERT_TRUE(staticBaseline);
  ASSERT_EQ(kStaticMetric, *staticBaseline->metric());

  lab.startFibServiceObservation();
  dynamicRtt.store(kLargeRtt);
  auto deadline = SparkTestClock::now() + kStepTimeout;
  ASSERT_NO_FATAL_FAILURE(
      expectSparkRouteAdd(lab, kTarget, kStaticIf, "fe80::202", deadline));
  ASSERT_NO_FATAL_FAILURE(expectDynamicMetric(*observer, kLargeRtt, deadline));

  staticRtt.store(kStaticStepRtt);
  ASSERT_TRUE(awaitSnapshot(
      [&] {
        std::vector<thrift::SparkNeighbor> neighbors;
        ctrl.sync_getNeighbors(neighbors);
        return std::ranges::any_of(neighbors, [](const auto& neighbor) {
          return *neighbor.nodeName() == kStatic &&
              *neighbor.state() == "ESTABLISHED" &&
              nearRtt(kStaticStepRtt, *neighbor.rttUs());
        });
      },
      SparkTestClock::now() + kStepTimeout));
  lab.advertisePrefix(kObserver, kMarker);
  deadline = SparkTestClock::now() + kTimeout;
  bool markerSeen = false;
  while (const auto call = nextFibWrite(lab, deadline)) {
    EXPECT_FALSE(mentionsPrefix(*call, kTarget));
    EXPECT_FALSE(mentionsPrefix(*call, kHealthy));
    if (mentionsPrefix(*call, kMarker)) {
      expectSparkFibWrite(*call, "addUnicastRoutes");
      expectSparkNextHop(*call, kMarker, "e2e-dut-3", "fe80::203");
      markerSeen = true;
      break;
    }
  }
  ASSERT_TRUE(markerSeen);
  const auto staticAfter = readAdjacency(*observer, kStatic);
  ASSERT_TRUE(staticAfter);
  EXPECT_EQ(kStaticMetric, *staticAfter->metric());
  EXPECT_EQ(*staticBaseline->rtt(), *staticAfter->rtt());
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kStatic}, 0ms));

  dynamicRtt.store(kSmallRtt);
  deadline = SparkTestClock::now() + kStepTimeout;
  ASSERT_NO_FATAL_FAILURE(
      expectSparkRouteAdd(lab, kTarget, kDynamicIf, "fe80::201", deadline));
  ASSERT_NO_FATAL_FAILURE(expectDynamicMetric(*observer, kSmallRtt, deadline));
  const auto staticFinal = readAdjacency(*observer, kStatic);
  ASSERT_TRUE(staticFinal);
  EXPECT_EQ(kStaticMetric, *staticFinal->metric());
  EXPECT_EQ(*staticBaseline->rtt(), *staticFinal->rtt());
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthy, {kObserver}, 0ms));
}

} // namespace
} // namespace openr::e2e
