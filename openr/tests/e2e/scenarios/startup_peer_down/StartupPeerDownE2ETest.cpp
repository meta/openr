/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
constexpr auto kTimeout = 12s;
constexpr auto kObserve = 400ms;
constexpr auto kFallback = 60s;
constexpr char kDut[] = "dut";
constexpr char kA[] = "healthy";
constexpr char kB[] = "pending";
constexpr char kArea[] = "0";
constexpr char kPrefixA[] = "2001:db8:72:a::/64";
constexpr char kPrefixB[] = "2001:db8:72:b::/64";
constexpr char kAdjB[] = "adj:pending";
constexpr char kAdjDut[] = "adj:dut";

CtrlClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return CtrlClient{std::move(channel)};
}

bool
awaitKvStoreSynced(CtrlClient& ctrl) {
  const auto deadline = Clock::now() + kTimeout;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&]() noexcept { evb.terminateLoopSoon(); });
  do {
    std::map<thrift::InitializationEvent, int64_t> events;
    ctrl.sync_getInitializationEvents(events);
    if (events.contains(thrift::InitializationEvent::KVSTORE_SYNCED)) {
      return true;
    }
    if (!timer->scheduleTimeout(20ms)) {
      return false;
    }
    evb.loopForever();
  } while (Clock::now() < deadline);
  return false;
}

void
expectPendingInputs(
    CtrlClient& ctrl,
    const std::string& prefixAKey,
    const std::string& prefixBKey) {
  thrift::Publication reply;
  ctrl.sync_getKvStoreKeyValsArea(
      reply, {kAdjDut, kAdjB, prefixAKey, prefixBKey}, kArea);
  const auto& keys = *reply.keyVals();
  EXPECT_TRUE(keys.contains(prefixAKey));
  EXPECT_TRUE(keys.contains(prefixBKey));
  EXPECT_FALSE(keys.contains(kAdjB));
  ASSERT_TRUE(keys.contains(kAdjDut));
  apache::thrift::CompactSerializer serializer;
  const auto db = readThriftObjStr<thrift::AdjacencyDatabase>(
      keys.at(kAdjDut).value().value(), serializer);
  EXPECT_TRUE(std::ranges::any_of(*db.adjacencies(), [](const auto& adj) {
    return *adj.otherNodeName() == kB && *adj.ifName() == "e2e-dut-2";
  }));
}

TEST(StartupPeerDownE2ETest, PendingPeerLossReleasesReciprocalGate) {
  apache::thrift::CompactSerializer serializer;
  const auto [keyB, dbB] =
      createPrefixKeyAndDb(kB, createPrefixEntry(toIpPrefix(kPrefixB)), kArea);
  auto pending = std::make_shared<FakeKvStoreHandler>(
      kB,
      thrift::KeyVals{{
          keyB.getPrefixKeyV2(),
          createThriftValue(1, kB, writeThriftObjStr(dbB, serializer)),
      }},
      kArea);
  OpenrE2eLab lab{kDut, [](thrift::OpenrConfig& config) {
                    config.decision_config()->unblock_initial_routes_ms() =
                        std::chrono::milliseconds{kFallback}.count();
                  }};
  lab.addPeer(kA);
  lab.addPeer(kB, pending);
  lab.startFibServiceObservation();
  const auto started = Clock::now();
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kA, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kB, /*isUp=*/true, kTimeout));

  folly::EventBase evb;
  auto ctrl = connect(evb, lab.controlPort());
  ASSERT_TRUE(awaitKvStoreSynced(ctrl)) << "KvStore must sync before peer loss";
  lab.advertisePrefix(kA, kPrefixA);
  const auto keyA = PrefixKey(kA, toIPNetwork(toIpPrefix(kPrefixA)), kArea);
  ASSERT_FALSE(lab.awaitFibServiceCall(kObserve));
  ASSERT_NO_FATAL_FAILURE(
      expectPendingInputs(ctrl, keyA.getPrefixKeyV2(), keyB.getPrefixKeyV2()));

  lab.setLinkUp(kB, /*isUp=*/false);
  ASSERT_TRUE(lab.awaitAdjacency(kB, /*isUp=*/false, kTimeout));
  const auto initial = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(initial) << "FibService did not sync after the pending peer left";
  EXPECT_LT(Clock::now() - started, kFallback);
  ASSERT_EQ("syncFib", initial->method);
  EXPECT_EQ(static_cast<int16_t>(thrift::FibClient::OPENR), initial->clientId);
  ASSERT_TRUE(initial->accepted);
  EXPECT_EQ((std::vector<std::string>{kPrefixA}), initial->acceptedPrefixes);
  EXPECT_EQ((std::vector<std::string>{kPrefixA}), initial->prefixes);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefixA, {kA}, 0ms));
  EXPECT_TRUE(lab.awaitRouteAbsent(kPrefixB, 0ms));

  const auto reverse = createAdjacency(
      kDut, "e2e-peer-2", "e2e-dut-2", "fe80::102", "0.0.0.0", 1, 0);
  const auto adjacency =
      createAdjDb(kB, {reverse}, 0, /*overLoadBit=*/false, kArea);
  pending->updateKey(
      kAdjB,
      createThriftValue(1, kB, writeThriftObjStr(adjacency, serializer)));
  lab.setLinkUp(kB, /*isUp=*/true);
  const auto restored = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(restored) << "FibService did not add the restored peer's prefix";
  EXPECT_EQ("addUnicastRoutes", restored->method);
  EXPECT_TRUE(restored->accepted);
  EXPECT_EQ((std::vector<std::string>{kPrefixB}), restored->acceptedPrefixes);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefixB, {kB}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefixA, {kA}, 0ms));
}

} // namespace
} // namespace openr::e2e
