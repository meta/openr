/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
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
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kDeadline = 20s;
constexpr char kDut[] = "dut";
constexpr char kArea[] = "0";
constexpr char kA[] = "peer-a";
constexpr char kB[] = "peer-b";
constexpr char kMarker[] = "e2e:outbound-marker";
constexpr char kRemote[] = "e2e:peer-a-only";

enum class TimeoutPhase { None, InitialDump, FinalWrite };
enum class Rpc { InitialDump, RetryDump, HeldWrite, AppliedWrite };

class ObservedPeer final : public FakeKvStoreHandler {
 public:
  ObservedPeer(
      std::string name, thrift::KeyVals keys, TimeoutPhase timeoutPhase)
      : FakeKvStoreHandler(std::move(name), std::move(keys), kArea),
        timeoutPhase_{timeoutPhase} {}

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override {
    const bool first = !sawDump_.exchange(true);
    if (*area == kArea && filter->senderId().value_or("") == kDut &&
        filter->keyValHashes().has_value()) {
      const auto it = filter->keyValHashes()->find(kMarker);
      if (it != filter->keyValHashes()->end() && !it->second.value()) {
        observe(
            first ? Rpc::InitialDump : Rpc::RetryDump, *it->second.version());
      }
    }
    if (first && timeoutPhase_ == TimeoutPhase::InitialDump) {
      co_await heldReply_;
    } else if (!first && timeoutPhase_ != TimeoutPhase::None) {
      co_await retryReply_;
    }
    co_return makeFilteredPublication(*filter, *area);
  }

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    const auto it = params->keyVals()->find(kMarker);
    const auto version = *area == kArea && it != params->keyVals()->end()
        ? std::optional{*it->second.version()}
        : std::nullopt;
    if (version && timeoutPhase_ == TimeoutPhase::FinalWrite &&
        !heldWrite_.exchange(true)) {
      observe(Rpc::HeldWrite, *version);
      co_await heldReply_;
      co_return;
    }
    mergeReceivedKeyValues(*params, *area);
    if (version) {
      observe(Rpc::AppliedWrite, *version);
    }
  }

  bool
  await(Rpc rpc, int64_t version) {
    std::unique_lock lock{mutex_};
    return changed_.wait_for(lock, kDeadline, [&] {
      return std::ranges::find(events_, std::pair{rpc, version}) !=
          events_.end();
    });
  }

  void
  allowRetryReply() {
    retryReply_.post();
  }

  void
  releaseRepliesForShutdown() {
    heldReply_.post();
    retryReply_.post();
  }

 private:
  void
  observe(Rpc rpc, int64_t version) {
    {
      std::lock_guard lock{mutex_};
      events_.emplace_back(rpc, version);
    }
    changed_.notify_one();
  }

  const TimeoutPhase timeoutPhase_;
  std::atomic<bool> sawDump_{false};
  std::atomic<bool> heldWrite_{false};
  folly::coro::Baton heldReply_;
  folly::coro::Baton retryReply_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<std::pair<Rpc, int64_t>> events_;
};

KvClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

void
publishMarker(KvClient& dut, const thrift::Value& value) {
  thrift::KeySetParams params;
  params.keyVals()->emplace(kMarker, value);
  dut.sync_setKvStoreKeyVals(params, kArea);
}

std::optional<thrift::Value>
readRemoteKey(KvClient& dut) {
  thrift::Publication reply;
  dut.sync_getKvStoreKeyValsArea(reply, {kRemote}, kArea);
  const auto it = reply.keyVals()->find(kRemote);
  if (it == reply.keyVals()->end()) {
    return std::nullopt;
  }
  return it->second;
}

void
expectMarker(const thrift::Value& expected, const ObservedPeer& peer) {
  const auto keys = peer.getKvStore();
  const auto it = keys.find(kMarker);
  ASSERT_NE(keys.end(), it);
  EXPECT_EQ(expected, it->second);
}

class KvStoreRpcRecoveryE2ETest : public testing::Test {
 protected:
  void
  TearDown() override {
    if (peerA_) {
      peerA_->releaseRepliesForShutdown();
    }
    lab_.stop();
  }

  void
  runSync(TimeoutPhase phase) {
    const auto original = createThriftValue(1, kDut, "original");
    const auto latest = createThriftValue(2, kDut, "published-during-retry");
    const auto remote = createThriftValue(1, kA, "seed");
    auto peerB = std::make_shared<ObservedPeer>(
        kB, thrift::KeyVals{}, TimeoutPhase::None);
    lab_.addPeer(kB, peerB);
    lab_.start();
    folly::EventBase evb;
    auto dut = connect(evb, lab_.controlPort());
    publishMarker(dut, original);
    ASSERT_TRUE(peerB->await(Rpc::AppliedWrite, 1)) << kB;
    ASSERT_FALSE(readRemoteKey(dut));

    peerA_ = std::make_shared<ObservedPeer>(
        kA, thrift::KeyVals{{kRemote, remote}}, phase);
    lab_.addPeer(kA, peerA_);
    ASSERT_TRUE(peerA_->await(Rpc::InitialDump, 1)) << kA;

    if (phase == TimeoutPhase::None) {
      ASSERT_TRUE(peerA_->await(Rpc::AppliedWrite, 1)) << kA;
      expectMarker(original, *peerA_);
      EXPECT_EQ(std::optional{remote}, readRemoteKey(dut));
      return;
    }

    if (phase == TimeoutPhase::FinalWrite) {
      ASSERT_TRUE(peerA_->await(Rpc::HeldWrite, 1)) << kA;
    }
    /* The first reply stays withheld. A new hash dump proves that the DUT
     * retried the exchange without a Spark or link change. */
    ASSERT_TRUE(peerA_->await(Rpc::RetryDump, 1)) << kA;
    EXPECT_TRUE(lab_.awaitNeighborState(kA, "ESTABLISHED", 2s));
    EXPECT_EQ(
        phase == TimeoutPhase::FinalWrite ? std::optional{remote}
                                          : std::nullopt,
        readRemoteKey(dut));

    const auto newRemote = createThriftValue(2, kA, "seeded-during-retry");
    peerA_->updateKey(kRemote, newRemote);
    publishMarker(dut, latest);
    ASSERT_TRUE(peerB->await(Rpc::AppliedWrite, 2)) << kB;
    expectMarker(latest, *peerB);
    EXPECT_FALSE(peerA_->getKvStore().contains(kMarker));

    /* No new DUT publish follows this release. A must receive the current
     * value in the final write of the resumed exchange. */
    peerA_->allowRetryReply();
    ASSERT_TRUE(peerA_->await(Rpc::AppliedWrite, 2)) << kA;
    expectMarker(latest, *peerA_);
    EXPECT_EQ(std::optional{newRemote}, readRemoteKey(dut));
  }

 private:
  OpenrE2eLab lab_{kDut};
  std::shared_ptr<ObservedPeer> peerA_;
};

TEST_F(KvStoreRpcRecoveryE2ETest, ExchangesKeysOnHealthyFullSync) {
  runSync(TimeoutPhase::None);
}

TEST_F(KvStoreRpcRecoveryE2ETest, RetriesAfterInitialDumpTimeout) {
  runSync(TimeoutPhase::InitialDump);
}

TEST_F(KvStoreRpcRecoveryE2ETest, RetriesAfterFinalWriteTimeout) {
  runSync(TimeoutPhase::FinalWrite);
}

} // namespace
} // namespace openr::e2e
