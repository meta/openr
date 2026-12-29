/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <map>
#include <memory>
#include <mutex>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
constexpr auto kDeadline = 20s;
constexpr char kArea[] = "0";
constexpr char kDut[] = "dut";
constexpr char kHeld[] = "held-peer";
constexpr char kHealthy[] = "healthy-peer";
constexpr char kChanging[] = "e2e:flood-budget:changing";
constexpr char kRetained[] = "e2e:flood-budget:retained";
constexpr char kMarker[] = "e2e:flood-budget:marker";
constexpr char kDeferred[] = "kvstore.flood.num_deferred_keys.0.sum";
constexpr char kResolved[] = "kvstore.flood.backpressure_resolved.0.count";
constexpr char kReconciled[] = "kvstore.flood.stuck_reconciled.0.count";

thrift::KeyVals
selectTestKeys(const thrift::KeyVals& keys) {
  thrift::KeyVals selected;
  for (const auto* key : {kChanging, kRetained, kMarker}) {
    const auto it = keys.find(key);
    if (it != keys.end()) {
      selected.emplace(*it);
    }
  }
  return selected;
}

class RecordingPeer final : public FakeKvStoreHandler {
 public:
  RecordingPeer(const char* name, bool holdFirstReply)
      : FakeKvStoreHandler(name, thrift::KeyVals{}, kArea),
        holdFirstReply_{holdFirstReply} {}

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    auto observed = *area == kArea && params->senderId().value_or("") == kDut
        ? selectTestKeys(*params->keyVals())
        : thrift::KeyVals{};
    mergeReceivedKeyValues(*params, *area);
    if (observed.empty()) {
      co_return;
    }

    bool holdReply{false};
    {
      std::lock_guard lock{mutex_};
      const auto it = observed.find(kChanging);
      holdReply = holdFirstReply_ && writes_.empty() && it != observed.end() &&
          *it->second.version() == 1;
      writes_.emplace_back(std::move(observed));
    }
    changed_.notify_one();
    if (holdReply) {
      co_await replyGate_;
    }
  }

  bool
  awaitWrites(std::size_t count) {
    std::unique_lock lock{mutex_};
    return changed_.wait_for(
        lock, kDeadline, [&] { return writes_.size() >= count; });
  }

  std::vector<thrift::KeyVals>
  writes() {
    std::lock_guard lock{mutex_};
    return writes_;
  }

  void
  releaseReply() {
    replyGate_.post();
  }

 private:
  const bool holdFirstReply_;
  folly::coro::Baton replyGate_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<thrift::KeyVals> writes_;
};

CtrlClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return CtrlClient{std::move(channel)};
}

thrift::PeersMap
getPeers(CtrlClient& dut) {
  thrift::PeersMap peers;
  dut.sync_getKvStorePeersArea(peers, kArea);
  return peers;
}

bool
isInitialized(const thrift::PeersMap& peers, const char* name) {
  const auto it = peers.find(name);
  return it != peers.end() &&
      *it->second.state() == thrift::KvStorePeerState::INITIALIZED;
}

bool
awaitInitialized(CtrlClient& dut) {
  const auto deadline = Clock::now() + kDeadline;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&]() noexcept { evb.terminateLoopSoon(); });
  for (;;) {
    const auto peers = getPeers(dut);
    if (isInitialized(peers, kHeld) && isInitialized(peers, kHealthy)) {
      return true;
    }
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(20ms, remaining))) {
      throw std::runtime_error("Could not schedule a KvStore peer-state probe");
    }
    evb.loopForever();
  }
}

void
publish(CtrlClient& dut, const thrift::KeyVals& values) {
  thrift::KeySetParams request;
  request.keyVals() = values;
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, request, kArea);
  ASSERT_TRUE(result.noMergeReasons()->empty());
}

thrift::KeyVals
readValues(CtrlClient& dut) {
  thrift::Publication reply;
  dut.sync_getKvStoreKeyValsArea(reply, {kChanging, kRetained, kMarker}, kArea);
  EXPECT_EQ(kArea, *reply.area());
  return std::move(*reply.keyVals());
}

struct Counters {
  int64_t deferred;
  int64_t resolved;
  int64_t reconciled;
};

Counters
readCounters(CtrlClient& dut) {
  std::map<std::string, int64_t> counters;
  dut.sync_getSelectedCounters(counters, {kDeferred, kResolved, kReconciled});
  return {counters[kDeferred], counters[kResolved], counters[kReconciled]};
}

class KvStoreFloodBudgetE2ETest : public testing::TestWithParam<bool> {
 protected:
  void
  SetUp() override {
    const auto preCompression = GetParam();
    lab_ = std::make_unique<OpenrE2eLab>(
        kDut, [preCompression](thrift::OpenrConfig& config) {
          auto& kv = *config.kvstore_config();
          kv.enable_flood_pub_pre_compression() = preCompression;
          // Any serialized publication exceeds the budget once its first send
          // is charged.
          kv.flood_mem_budget_bytes() = 1;
        });
    held_ = std::make_shared<RecordingPeer>(kHeld, /*holdFirstReply=*/true);
    healthy_ =
        std::make_shared<RecordingPeer>(kHealthy, /*holdFirstReply=*/false);
    lab_->addPeer(kHeld, held_);
    lab_->addPeer(kHealthy, healthy_);
    lab_->start();
  }

  void
  TearDown() override {
    if (held_) {
      held_->releaseReply();
    }
    if (lab_) {
      lab_->stop();
    }
  }

  void
  expectWrites(const std::vector<thrift::KeyVals>& expected) {
    ASSERT_TRUE(healthy_->awaitWrites(expected.size())) << kHealthy;
    ASSERT_TRUE(held_->awaitWrites(expected.size())) << kHeld;
    EXPECT_EQ(expected, healthy_->writes()) << kHealthy;
    EXPECT_EQ(expected, held_->writes()) << kHeld;
  }

  std::unique_ptr<OpenrE2eLab> lab_;
  std::shared_ptr<RecordingPeer> held_;
  std::shared_ptr<RecordingPeer> healthy_;
};

TEST_P(KvStoreFloodBudgetE2ETest, HeldReplyControlsAreaFloodAndCoalescing) {
  folly::EventBase evb;
  auto dut = connect(evb, lab_->controlPort());
  ASSERT_TRUE(awaitInitialized(dut));
  const auto initialPeers = getPeers(dut);

  const thrift::KeyVals first{{kChanging, createThriftValue(1, kDut, "first")}};
  const thrift::KeyVals second{
      {kChanging, createThriftValue(2, kDut, "superseded")},
      {kRetained, createThriftValue(1, kDut, "retain-during-coalescing")}};
  const thrift::KeyVals third{
      {kChanging, createThriftValue(3, kDut, "latest")},
      {kMarker, createThriftValue(1, kDut, "end-of-deferred-input")}};
  auto latest = third;
  latest.emplace(kRetained, second.at(kRetained));

  ASSERT_NO_FATAL_FAILURE(publish(dut, first));
  ASSERT_NO_FATAL_FAILURE(expectWrites({first}));
  const auto before = readCounters(dut);

  ASSERT_NO_FATAL_FAILURE(publish(dut, second));
  const bool budgetEnabled = GetParam();
  if (!budgetEnabled) {
    ASSERT_NO_FATAL_FAILURE(expectWrites({first, second}));
  }
  ASSERT_NO_FATAL_FAILURE(publish(dut, third));
  EXPECT_EQ(latest, readValues(dut));

  const auto whileHeld = readCounters(dut);
  if (budgetEnabled) {
    EXPECT_GE(whileHeld.deferred - before.deferred, 4);
    EXPECT_EQ(before.resolved, whileHeld.resolved);
    EXPECT_EQ(std::vector{first}, healthy_->writes()) << kHealthy;
    EXPECT_EQ(std::vector{first}, held_->writes()) << kHeld;
  } else {
    EXPECT_EQ(before.deferred, whileHeld.deferred);
    ASSERT_NO_FATAL_FAILURE(expectWrites({first, second, third}));
  }

  held_->releaseReply();
  if (budgetEnabled) {
    /* No publication follows the release. The completion must drain one batch
     * with the latest version, the independent retained key, and the marker. */
    ASSERT_NO_FATAL_FAILURE(expectWrites({first, latest}));
    EXPECT_GT(readCounters(dut).resolved, whileHeld.resolved);
  }
  EXPECT_EQ(latest, selectTestKeys(healthy_->getKvStore())) << kHealthy;
  EXPECT_EQ(latest, selectTestKeys(held_->getKvStore())) << kHeld;

  /* The held RPC must complete normally. A timeout and resync must not satisfy
   * the recovery assertions. */
  const auto finalPeers = getPeers(dut);
  for (const auto* name : {kHeld, kHealthy}) {
    ASSERT_TRUE(isInitialized(finalPeers, name)) << name;
    EXPECT_EQ(
        initialPeers.at(name).flaps().to_optional(),
        finalPeers.at(name).flaps().to_optional())
        << name;
  }
  EXPECT_EQ(before.reconciled, readCounters(dut).reconciled);
}

INSTANTIATE_TEST_SUITE_P(
    FloodPreCompression,
    KvStoreFloodBudgetE2ETest,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "BudgetEnabled" : "BudgetDisabled";
    });

} // namespace
} // namespace openr::e2e
