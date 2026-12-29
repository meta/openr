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
#include <map>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/ScopeGuard.h>
#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
constexpr auto kPhase = 12s;
constexpr auto kObserve = 250ms;
constexpr char kDut[] = "dut";
constexpr char kA[] = "healthy";
constexpr char kB[] = "held";
constexpr char kAreaA[] = "healthy-area";
constexpr char kAreaB[] = "0";
constexpr char kPrefixA[] = "2001:db8:71:a::/64";
constexpr char kPrefixB[] = "2001:db8:71:b::/64";
constexpr char kAdjB[] = "adj:held";
constexpr char kDutAdj[] = "adj:dut";

class HeldDumpPeer final : public FakeKvStoreHandler {
 public:
  explicit HeldDumpPeer(thrift::KeyVals keys)
      : FakeKvStoreHandler(kB, std::move(keys), kAreaB) {}

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override {
    if (*area == kAreaB && filter->senderId().value_or("") == kDut &&
        filter->keyValHashes().has_value()) {
      if (!sawFirst_.exchange(true)) {
        firstDump.post();
        co_await failFirst;
        thrift::KvStoreError error;
        error.message() = "E2E first dump rejected";
        throw error;
      }
      if (!sawRetry_.exchange(true)) {
        retryDump.post();
      }
      co_await allowRetry;
    }
    co_return makeFilteredPublication(*filter, *area);
  }

  folly::Baton<> firstDump;
  folly::Baton<> retryDump;
  folly::coro::Baton failFirst;
  folly::coro::Baton allowRetry;

 private:
  std::atomic<bool> sawFirst_{false};
  std::atomic<bool> sawRetry_{false};
};

Topology
makeTopology(uint16_t& port) {
  NodeOptions dut;
  dut.areas = {kAreaA, kAreaB};
  dut.customizeConfig = [&port](thrift::OpenrConfig& config) {
    port = static_cast<uint16_t>(*config.thrift_server()->kvstore_peer_port());
    config.decision_config()->unblock_initial_routes_ms() = 60'000;
    config.adj_hold_time_s() = 3;
    config.kvstore_config()->kvstore_sync_timeout_ms() = 45'000;
    for (auto& area : *config.areas()) {
      if (*area.area_id() == kAreaB) {
        area.include_interface_regexes() = {"^e2e-dut-2$"};
        area.neighbor_regexes() = {"^held$"};
      }
    }
  };
  NodeOptions healthy;
  healthy.areas = {kAreaA};
  LinkOptions link;
  link.area = kAreaA;
  return TopologyBuilder{"startup-first-dump-error"}
      .realNode(kDut, dut)
      .syntheticNode(kA, healthy)
      .link(kDut, kA, link)
      .prefix(kA, kPrefixA, PrefixOptions{.area = kAreaA, .tags = {}})
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

bool
healthyAreaReady(KvClient& dut) {
  thrift::PeersMap peers;
  dut.sync_getKvStorePeersArea(peers, kAreaA);
  return peers.contains(kA) &&
      *peers.at(kA).state() == thrift::KvStorePeerState::INITIALIZED;
}

bool
localAdjacencyReady(KvClient& dut) {
  thrift::Publication reply;
  dut.sync_getKvStoreKeyValsArea(reply, {kDutAdj}, kAreaB);
  const auto it = reply.keyVals()->find(kDutAdj);
  if (it == reply.keyVals()->end() || !it->second.value()) {
    return false;
  }
  apache::thrift::CompactSerializer serializer;
  const auto db = readThriftObjStr<thrift::AdjacencyDatabase>(
      *it->second.value(), serializer);
  return std::ranges::any_of(*db.adjacencies(), [](const auto& adj) {
    return *adj.otherNodeName() == kB && *adj.ifName() == "e2e-dut-2";
  });
}

bool
awaitHealthyAndLocalAdjacency(KvClient& dut) {
  const auto deadline = Clock::now() + kPhase;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&]() noexcept { evb.terminateLoopSoon(); });
  do {
    if (healthyAreaReady(dut) && localAdjacencyReady(dut)) {
      return true;
    }
    if (!timer->scheduleTimeout(20ms)) {
      return false;
    }
    evb.loopForever();
  } while (Clock::now() < deadline);
  return false;
}

std::pair<PrefixKey, thrift::Value>
heldPrefix() {
  const auto [key, db] =
      createPrefixKeyAndDb(kB, createPrefixEntry(toIpPrefix(kPrefixB)), kAreaB);
  apache::thrift::CompactSerializer serializer;
  return {key, createThriftValue(1, kB, writeThriftObjStr(db, serializer))};
}

void
publishReverse(KvClient& dut) {
  const auto reverse = createAdjacency(
      kDut, "e2e-peer-2", "e2e-dut-2", "fe80::102", "0.0.0.0", 1, 0);
  const auto db = createAdjDb(kB, {reverse}, 0, /*overLoadBit=*/false, kAreaB);
  apache::thrift::CompactSerializer serializer;
  thrift::KeySetParams params;
  params.keyVals()->emplace(
      kAdjB, createThriftValue(1, kB, writeThriftObjStr(db, serializer)));
  params.senderId() = kB;
  params.nodeIds() = {kB};
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, params, kAreaB);
  ASSERT_TRUE(result.noMergeReasons()->empty());
}

TEST(StartupFirstDumpErrorE2ETest, FirstErrorReleasesStartupBeforeRetry) {
  const auto [key, value] = heldPrefix();
  const auto prefixKey = key.getPrefixKeyV2();
  auto held =
      std::make_shared<HeldDumpPeer>(thrift::KeyVals{{prefixKey, value}});
  uint16_t port{0};
  OpenrE2eLab lab{makeTopology(port)};
  SCOPE_EXIT {
    held->failFirst.post();
    held->allowRetry.post();
  };
  lab.addPeer(kB, held);
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_TRUE(held->firstDump.try_wait_for(kPhase)) << kB;

  folly::EventBase evb;
  auto dut = KvClient{connect(evb, port)};
  auto ctrl = CtrlClient{connect(evb, lab.controlPort())};
  ASSERT_TRUE(awaitHealthyAndLocalAdjacency(dut));
  ASSERT_NO_FATAL_FAILURE(publishReverse(dut));
  thrift::Publication heldInputs;
  dut.sync_getKvStoreKeyValsArea(heldInputs, {kAdjB, prefixKey}, kAreaB);
  EXPECT_EQ(1, heldInputs.keyVals()->count(kAdjB));
  EXPECT_FALSE(heldInputs.keyVals()->contains(prefixKey));
  EXPECT_FALSE(lab.awaitFibServiceCall(kObserve));
  std::map<thrift::InitializationEvent, int64_t> events;
  ctrl.sync_getInitializationEvents(events);
  ASSERT_FALSE(events.contains(thrift::InitializationEvent::KVSTORE_SYNCED));

  held->failFirst.post();
  ASSERT_TRUE(held->retryDump.try_wait_for(kPhase)) << kB;
  const auto initial = lab.awaitFibServiceCall(kPhase);
  ASSERT_TRUE(initial) << "Missing first FibService sync while retry is held";
  ASSERT_EQ("syncFib", initial->method);
  EXPECT_EQ(static_cast<int16_t>(thrift::FibClient::OPENR), initial->clientId);
  ASSERT_TRUE(initial->accepted);
  EXPECT_EQ((std::vector<std::string>{kPrefixA}), initial->acceptedPrefixes);
  EXPECT_EQ((std::vector<std::string>{kPrefixA}), initial->prefixes);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kPrefixA, {kA}, 0ms));
  EXPECT_TRUE(lab.awaitRouteAbsent(kPrefixB, 0ms));
  events.clear();
  ctrl.sync_getInitializationEvents(events);
  EXPECT_TRUE(events.contains(thrift::InitializationEvent::KVSTORE_SYNCED));

  held->allowRetry.post();
  const auto recovered = lab.awaitFibServiceCall(kPhase);
  ASSERT_TRUE(recovered) << "Missing FibService add after held retry release";
  EXPECT_EQ("addUnicastRoutes", recovered->method);
  EXPECT_TRUE(recovered->accepted);
  EXPECT_EQ((std::vector<std::string>{kPrefixB}), recovered->acceptedPrefixes);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefixB, {kB}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefixA, {kA}, 0ms));
}

} // namespace
} // namespace openr::e2e
