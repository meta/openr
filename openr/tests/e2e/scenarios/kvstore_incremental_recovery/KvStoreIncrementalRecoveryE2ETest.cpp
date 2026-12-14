/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>
#include <folly/io/async/AsyncSocket.h>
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
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using PeerState = thrift::KvStorePeerState;
constexpr auto kDeadline = 15s;
constexpr char kArea[] = "0";
constexpr char kDut[] = "dut";
constexpr char kRecovering[] = "recovering-peer";
constexpr char kHealthy[] = "healthy-peer";
constexpr char kTarget[] = "e2e:incremental-recovery:target";
constexpr char kDuringRetry[] = "e2e:incremental-recovery:pending";
constexpr char kAfterRetry[] = "e2e:incremental-recovery:live";

bool
isTestKey(const std::string& key) {
  return key == kTarget || key == kDuringRetry || key == kAfterRetry;
}

thrift::KeyVals
selectTestKeys(const thrift::KeyVals& keys) {
  thrift::KeyVals selected;
  for (const auto& [key, value] : keys) {
    if (isTestKey(key)) {
      selected.emplace(key, value);
    }
  }
  return selected;
}

struct Write {
  thrift::KeyVals values;
  std::vector<std::string> path;
  bool heldReply;

  bool operator==(const Write&) const = default;
};

class RecordingPeer final : public FakeKvStoreHandler {
 public:
  explicit RecordingPeer(const char* name)
      : FakeKvStoreHandler(name, thrift::KeyVals{}, kArea) {}

  folly::coro::Task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    auto values = *area == kArea && params->senderId().value_or("") == kDut
        ? selectTestKeys(*params->keyVals())
        : thrift::KeyVals{};
    auto path = params->nodeIds().value_or(std::vector<std::string>{});
    mergeReceivedKeyValues(*params, *area);
    if (values.empty()) {
      co_return;
    }

    bool hold;
    {
      std::lock_guard lock{mutex_};
      hold = std::exchange(holdWrite_, false);
      holdRetryDump_ |= hold;
      writes_.push_back({std::move(values), std::move(path), hold});
    }
    changed_.notify_all();
    if (hold) {
      co_await writeGate_;
    }
  }

  struct RetryDump {
    thrift::KeyVals hashes;
    std::vector<std::string> requestedKeys;
  };

  folly::coro::Task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override {
    const bool hashDump = *area == kArea &&
        filter->senderId().value_or("") == kDut &&
        filter->keyValHashes().has_value();
    bool hold = false;
    thrift::KeyVals hashes;
    if (hashDump) {
      std::lock_guard lock{mutex_};
      ++dumpCount_;
      hold = std::exchange(holdRetryDump_, false);
      if (hold) {
        hashes = selectTestKeys(*filter->keyValHashes());
      }
    }
    auto response = makeFilteredPublication(*filter, *area);
    if (hold) {
      RetryDump dump{std::move(hashes), {}};
      for (const auto& key : *response->tobeUpdatedKeys()) {
        if (isTestKey(key)) {
          dump.requestedKeys.push_back(key);
        }
      }
      {
        std::lock_guard lock{mutex_};
        retryDump_ = std::move(dump);
      }
      changed_.notify_all();
      co_await retryGate_;
    }
    co_return response;
  }

  void
  withholdNextTestWriteReply() {
    std::lock_guard lock{mutex_};
    holdWrite_ = true;
  }

  bool
  awaitWrites(std::size_t count) {
    std::unique_lock lock{mutex_};
    return changed_.wait_for(
        lock, kDeadline, [&] { return writes_.size() >= count; });
  }

  std::optional<RetryDump>
  awaitRetryDump() {
    std::unique_lock lock{mutex_};
    changed_.wait_for(lock, kDeadline, [&] { return retryDump_.has_value(); });
    return retryDump_;
  }

  std::vector<Write>
  writes() const {
    std::lock_guard lock{mutex_};
    return writes_;
  }

  std::size_t
  dumpCount() const {
    std::lock_guard lock{mutex_};
    return dumpCount_;
  }

  void
  releaseRetryDump() {
    retryGate_.post();
  }

  void
  releaseForShutdown() {
    writeGate_.post();
    releaseRetryDump();
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<Write> writes_;
  std::optional<RetryDump> retryDump_;
  std::size_t dumpCount_{0};
  bool holdWrite_{false};
  bool holdRetryDump_{false};
  folly::coro::Baton writeGate_;
  folly::coro::Baton retryGate_;
};

CtrlClient
connect(folly::EventBase& evb, std::uint16_t port) {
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

void
publish(CtrlClient& dut, const thrift::KeyVals& values) {
  thrift::KeySetParams request;
  request.keyVals() = values;
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, request, kArea);
  ASSERT_TRUE(result.noMergeReasons()->empty());
}

Write
received(thrift::KeyVals values, bool heldReply = false) {
  return {std::move(values), {kDut}, heldReply};
}

class KvStoreIncrementalRecoveryE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.addPeer(kRecovering, recovering_);
    lab_.addPeer(kHealthy, healthy_);
    lab_.start();
  }

  void
  TearDown() override {
    recovering_->releaseForShutdown();
    lab_.stop();
  }

  OpenrE2eLab lab_{kDut, [](thrift::OpenrConfig& config) {
                     auto& kv = *config.kvstore_config();
                     kv.enable_flood_pub_pre_compression() = false;
                     kv.flood_rate().reset();
                   }};
  std::shared_ptr<RecordingPeer> recovering_{
      std::make_shared<RecordingPeer>(kRecovering)};
  std::shared_ptr<RecordingPeer> healthy_{
      std::make_shared<RecordingPeer>(kHealthy)};
};

TEST_F(KvStoreIncrementalRecoveryE2ETest, MissingFloodReplyResyncsCurrentKeys) {
  folly::EventBase evb;
  auto dut = connect(evb, lab_.controlPort());
  const auto v1 = createThriftValue(1, kDut, "baseline");
  const auto v2 = createThriftValue(2, kDut, "applied-without-a-reply");
  const auto v3 = createThriftValue(3, kDut, "superseded-during-sync");
  const auto v4 = createThriftValue(4, kDut, "current-at-final-sync");
  const thrift::KeyVals baseline{{kTarget, v1}};
  const thrift::KeyVals missedReply{{kTarget, v2}};
  const thrift::KeyVals superseded{{kTarget, v3}};
  const thrift::KeyVals current{
      {kTarget, v4}, {kDuringRetry, createThriftValue(1, kDut, "pending")}};
  const thrift::KeyVals live{
      {kAfterRetry, createThriftValue(1, kDut, "live-after-retry")}};

  ASSERT_NO_FATAL_FAILURE(publish(dut, baseline));
  ASSERT_TRUE(recovering_->awaitWrites(1)) << kRecovering;
  ASSERT_TRUE(healthy_->awaitWrites(1)) << kHealthy;
  const auto before = getPeers(dut);
  ASSERT_EQ(PeerState::INITIALIZED, *before.at(kRecovering).state());
  ASSERT_EQ(PeerState::INITIALIZED, *before.at(kHealthy).state());
  const auto recoveringDumps = recovering_->dumpCount();
  const auto healthyDumps = healthy_->dumpCount();

  recovering_->withholdNextTestWriteReply();
  ASSERT_NO_FATAL_FAILURE(publish(dut, missedReply));
  ASSERT_TRUE(recovering_->awaitWrites(2)) << kRecovering;
  ASSERT_TRUE(healthy_->awaitWrites(2)) << kHealthy;
  const auto retry = recovering_->awaitRetryDump();
  ASSERT_TRUE(retry.has_value()) << kRecovering;
  auto hashOnly = v2;
  hashOnly.value().reset();
  EXPECT_EQ((thrift::KeyVals{{kTarget, hashOnly}}), retry->hashes);
  ASSERT_TRUE(retry->requestedKeys.empty());

  const auto syncing = getPeers(dut);
  ASSERT_EQ(PeerState::SYNCING, *syncing.at(kRecovering).state());
  EXPECT_EQ(PeerState::INITIALIZED, *syncing.at(kHealthy).state());
  EXPECT_EQ(
      *before.at(kRecovering).flaps() + 1, *syncing.at(kRecovering).flaps());
  EXPECT_TRUE(lab_.awaitNeighborState(kRecovering, "ESTABLISHED", 500ms));

  ASSERT_NO_FATAL_FAILURE(publish(dut, superseded));
  ASSERT_TRUE(healthy_->awaitWrites(3)) << kHealthy;
  ASSERT_NO_FATAL_FAILURE(publish(dut, current));
  ASSERT_TRUE(healthy_->awaitWrites(4)) << kHealthy;
  EXPECT_EQ(
      (std::vector{
          received(baseline), received(missedReply, /*heldReply=*/true)}),
      recovering_->writes());

  /* The captured hash reply requests neither test key. Only the writes made
   * while SYNCING can supply the final sync's test keys. */
  recovering_->releaseRetryDump();
  ASSERT_TRUE(recovering_->awaitWrites(3)) << kRecovering;
  const auto after = getPeers(dut);
  EXPECT_EQ(PeerState::INITIALIZED, *after.at(kRecovering).state());
  EXPECT_EQ(PeerState::INITIALIZED, *after.at(kHealthy).state());
  EXPECT_EQ(
      *syncing.at(kRecovering).flaps() + 1, *after.at(kRecovering).flaps());
  EXPECT_EQ(*before.at(kHealthy).flaps(), *after.at(kHealthy).flaps());

  ASSERT_NO_FATAL_FAILURE(publish(dut, live));
  ASSERT_TRUE(recovering_->awaitWrites(4)) << kRecovering;
  ASSERT_TRUE(healthy_->awaitWrites(5)) << kHealthy;
  EXPECT_EQ(
      (std::vector{
          received(baseline),
          received(missedReply, /*heldReply=*/true),
          received(current),
          received(live)}),
      recovering_->writes());
  EXPECT_EQ(
      (std::vector{
          received(baseline),
          received(missedReply),
          received(superseded),
          received(current),
          received(live)}),
      healthy_->writes());
  EXPECT_EQ(recoveringDumps + 1, recovering_->dumpCount());
  EXPECT_EQ(healthyDumps, healthy_->dumpCount());

  auto finalValues = current;
  finalValues.insert(live.begin(), live.end());
  EXPECT_EQ(finalValues, selectTestKeys(recovering_->getKvStore()));
  EXPECT_EQ(finalValues, selectTestKeys(healthy_->getKvStore()));
}

} // namespace
} // namespace openr::e2e
