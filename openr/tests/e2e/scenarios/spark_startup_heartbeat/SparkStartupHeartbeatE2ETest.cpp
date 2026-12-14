/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <map>
#include <utility>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/spark_discovery_window/SparkFibObserver.h>
#include <openr/tests/e2e/scenarios/spark_startup_heartbeat/SparkHeartbeatObserver.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Event = thrift::InitializationEvent;
constexpr char kPeer[] = "spine";
constexpr char kMarker[] = "2001:db8:76:1::/64";

TEST(SparkStartupHeartbeatE2ETest, HoldsAdjacencyUntilFirstAcceptedFibSync) {
  SparkHeartbeatObserver observer{"dut"};
  OpenrE2eLab lab{"dut"};
  lab.addPeer(kPeer, {}, {}, [&](const auto&, const std::string& bytes) {
    observer.onPacket(bytes);
  });
  lab.setFibServiceWriteHealthy(/*isHealthy=*/false);
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_TRUE(lab.awaitNeighborState(kPeer, "ESTABLISHED", 5s));
  const auto rejected = lab.awaitFibServiceCall(10s);
  ASSERT_TRUE(rejected);
  ASSERT_EQ("syncFib", rejected->method);
  ASSERT_FALSE(rejected->accepted);

  const auto heldDeadline = SparkTestClock::now() + 25s;
  const auto first = observer.next(heldDeadline);
  ASSERT_TRUE(first);
  ASSERT_TRUE(first->holdAdjacency);
  const auto second = observer.next(heldDeadline);
  ASSERT_TRUE(second);
  ASSERT_TRUE(second->holdAdjacency);
  EXPECT_LT(first->sequence, second->sequence);

  folly::EventBase evb;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", lab.controlPort());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(3000);
  apache::thrift::Client<thrift::OpenrCtrl> ctrl{std::move(channel)};
  std::map<Event, std::int64_t> events;
  ctrl.sync_getInitializationEvents(events);
  ASSERT_FALSE(events.contains(Event::INITIALIZED));
  lab.setFibServiceWriteHealthy(/*isHealthy=*/true);

  const auto recoveryDeadline = SparkTestClock::now() + 20s;
  auto sync = nextFibWrite(lab, recoveryDeadline);
  while (sync && !sync->accepted) {
    ASSERT_EQ("syncFib", sync->method);
    sync = nextFibWrite(lab, recoveryDeadline);
  }
  ASSERT_TRUE(sync);
  ASSERT_NO_FATAL_FAILURE(expectSparkFibWrite(*sync, "syncFib"));
  const auto clearDeadline = sync->completedAt + 2s;
  auto heartbeat = observer.next(clearDeadline);
  while (heartbeat && heartbeat->holdAdjacency) {
    heartbeat = observer.next(clearDeadline);
  }
  ASSERT_TRUE(heartbeat) << "DUT did not release hold after the accepted sync";
  EXPECT_LE(sync->completedAt, heartbeat->receivedAt);
  EXPECT_LE(heartbeat->receivedAt, clearDeadline);
  EXPECT_LT(second->sequence, heartbeat->sequence);

  lab.advertisePrefix(kPeer, kMarker);
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab, kMarker, "e2e-dut-1", "fe80::201", SparkTestClock::now() + 5s));
}

} // namespace
} // namespace openr::e2e
