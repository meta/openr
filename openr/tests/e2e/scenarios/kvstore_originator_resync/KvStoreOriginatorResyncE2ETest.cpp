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
#include <limits>
#include <map>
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
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using Reason = thrift::KvStoreNoMergeReason;

constexpr auto kTimeout = 15s;
constexpr char kDut[] = "dut";
constexpr char kArea[] = "0";
constexpr char kOrigin[] = "peer-z-originator";
constexpr char kRelay[] = "peer-b-relay";
constexpr char kTarget[] = "e2e:originator-resync:target";
constexpr char kBaseline[] = "e2e:originator-resync:baseline";
constexpr char kRelayBarrier[] = "e2e:originator-resync:relay-barrier";
constexpr char kHealthyProbe[] = "e2e:originator-resync:healthy-peer";
constexpr char kPending[] = "e2e:originator-resync:held-sync";
constexpr char kLoopBarrier[] = "e2e:originator-resync:loop-barrier";

enum class Mismatch { MissingValue, DataVersion, OriginatorId };

class ObservedKvPeer final : public FakeKvStoreHandler {
 public:
  explicit ObservedKvPeer(const std::string& name)
      : FakeKvStoreHandler(name, thrift::KeyVals{}, kArea) {}

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override {
    bool hold = false;
    if (*area == kArea && filter->senderId().value_or("") == kDut &&
        filter->keyValHashes().has_value()) {
      {
        std::lock_guard lock{mutex_};
        ++dumpCount_;
        hold = std::exchange(holdNextDump_, false);
      }
      changed_.notify_all();
    }
    if (hold) {
      co_await releaseDump_;
    }
    co_return makeFilteredPublication(*filter, *area);
  }

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    std::vector<std::string> keys;
    std::vector<std::string> path;
    if (*area == kArea && params->senderId().value_or("") == kDut) {
      keys.reserve(params->keyVals()->size());
      for (const auto& entry : *params->keyVals()) {
        keys.push_back(entry.first);
      }
      path = params->nodeIds().value_or(std::vector<std::string>{});
    }
    mergeReceivedKeyValues(*params, *area);
    if (!keys.empty()) {
      {
        std::lock_guard lock{mutex_};
        for (const auto& key : keys) {
          auto& delivery = deliveries_[key];
          ++delivery.count;
          delivery.path = path;
        }
      }
      changed_.notify_all();
    }
    co_return;
  }

  struct Delivery {
    std::size_t count{0};
    std::vector<std::string> path;
  };

  bool
  awaitDelivery(const std::string& key) {
    std::unique_lock lock{mutex_};
    return changed_.wait_for(
        lock, kTimeout, [&] { return deliveries_.contains(key); });
  }

  Delivery
  delivery(const std::string& key) const {
    std::lock_guard lock{mutex_};
    const auto it = deliveries_.find(key);
    return it == deliveries_.end() ? Delivery{} : it->second;
  }

  std::size_t
  dumpCount() const {
    std::lock_guard lock{mutex_};
    return dumpCount_;
  }

  bool
  awaitDumpAfter(std::size_t baseline) {
    std::unique_lock lock{mutex_};
    return changed_.wait_for(
        lock, kTimeout, [&] { return dumpCount_ > baseline; });
  }

  void
  holdNextDump() {
    std::lock_guard lock{mutex_};
    holdNextDump_ = true;
  }

  void
  releaseReplies() {
    releaseDump_.post();
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable changed_;
  std::map<std::string, Delivery> deliveries_;
  std::size_t dumpCount_{0};
  bool holdNextDump_{false};
  folly::coro::Baton releaseDump_;
};

template <typename Client>
std::unique_ptr<Client>
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 3000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return std::make_unique<Client>(std::move(channel));
}

void
expectRejected(
    const thrift::SetKeyValsResult& result,
    const std::string& key,
    Reason reason) {
  const thrift::NoMergeMap expected{{key, reason}};
  EXPECT_EQ(expected, *result.noMergeReasons());
}

class KvStoreOriginatorResyncE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.addPeer(kOrigin, origin_);
    lab_.addPeer(kRelay, relay_);
    lab_.start();
    ASSERT_TRUE(lab_.awaitAdjacency(kOrigin, /*isUp=*/true, kTimeout));
    ASSERT_TRUE(lab_.awaitAdjacency(kRelay, /*isUp=*/true, kTimeout));
    auto ctrl = connect<CtrlClient>(evb_, lab_.controlPort());
    thrift::OpenrConfig config;
    ctrl->sync_getRunningConfigThrift(config);
    const auto port = config.thrift_server()->kvstore_peer_port().to_optional();
    ASSERT_TRUE(port.has_value());
    ASSERT_GT(*port, 0);
    ASSERT_LE(*port, std::numeric_limits<uint16_t>::max());
    dut_ = connect<KvClient>(evb_, static_cast<uint16_t>(*port));
    ASSERT_NO_FATAL_FAILURE(publishMarker(kBaseline));
    ASSERT_TRUE(origin_->awaitDelivery(kBaseline));
    ASSERT_TRUE(relay_->awaitDelivery(kBaseline));
    ASSERT_TRUE(awaitBothInitialized());
    ASSERT_GT(origin_->dumpCount(), 0);
    ASSERT_GT(relay_->dumpCount(), 0);
  }

  void
  TearDown() override {
    origin_->releaseReplies();
    lab_.stop();
  }

  bool
  awaitBothInitialized() {
    const auto deadline = std::chrono::steady_clock::now() + kTimeout;
    do {
      thrift::PeersMap peers;
      dut_->sync_getKvStorePeersArea(peers, kArea);
      const auto initialized = [&](const std::string& name) {
        const auto it = peers.find(name);
        return it != peers.end() &&
            *it->second.state() == thrift::KvStorePeerState::INITIALIZED;
      };
      if (initialized(kOrigin) && initialized(kRelay)) {
        return true;
      }
    } while (std::chrono::steady_clock::now() < deadline);
    return false;
  }

  thrift::SetKeyValsResult
  publish(
      const std::string& key,
      const thrift::Value& value,
      const std::vector<std::string>& path = {}) {
    thrift::KeySetParams params;
    params.keyVals()->emplace(key, value);
    if (!path.empty()) {
      params.nodeIds() = path;
      params.senderId() = path.back();
    }
    thrift::SetKeyValsResult result;
    dut_->sync_setKvStoreKeyValues(result, params, kArea);
    return result;
  }

  void
  publishMarker(const std::string& key) {
    const auto result = publish(key, createThriftValue(1, kDut, key));
    ASSERT_TRUE(result.noMergeReasons()->empty());
  }

  std::optional<thrift::Value>
  readKey(const std::string& key) {
    thrift::Publication publication;
    dut_->sync_getKvStoreKeyValsArea(publication, {key}, kArea);
    const auto it = publication.keyVals()->find(key);
    return it == publication.keyVals()->end() ? std::nullopt
                                              : std::optional{it->second};
  }

  void
  runMismatch(Mismatch mismatch) {
    const auto version = mismatch == Mismatch::DataVersion ? 2 : 1;
    const auto correct =
        createThriftValue(version, kOrigin, "current", 300'000);
    if (mismatch != Mismatch::MissingValue) {
      // At equal versions, kOrigin sorts after kRelay and wins the merge.
      const std::string priorOrigin =
          mismatch == Mismatch::OriginatorId ? kRelay : kOrigin;
      const auto prior = createThriftValue(1, priorOrigin, "prior");
      const auto result = publish(kTarget, prior, {priorOrigin});
      ASSERT_TRUE(result.noMergeReasons()->empty());
    }
    const auto before = readKey(kTarget);
    ASSERT_EQ(mismatch != Mismatch::MissingValue, before.has_value());
    origin_->updateKey(kTarget, correct);
    relay_->updateKey(kTarget, correct);
    auto ttlOnly = correct;
    ttlOnly.value().reset();
    ttlOnly.hash().reset();
    ttlOnly.ttlVersion() = 1;

    const auto originDumps = origin_->dumpCount();
    const auto relayDumps = relay_->dumpCount();
    origin_->holdNextDump();
    const auto relayed = publish(kTarget, ttlOnly, {kOrigin, kRelay});
    expectRejected(relayed, kTarget, Reason::NO_NEED_TO_UPDATE);
    ASSERT_NO_FATAL_FAILURE(publishMarker(kRelayBarrier));
    ASSERT_TRUE(origin_->awaitDelivery(kRelayBarrier));
    ASSERT_TRUE(relay_->awaitDelivery(kRelayBarrier));
    ASSERT_EQ(originDumps, origin_->dumpCount());
    ASSERT_EQ(relayDumps, relay_->dumpCount());
    EXPECT_EQ(before, readKey(kTarget));

    expectRejected(
        publish(kTarget, ttlOnly, {kOrigin}),
        kTarget,
        Reason::INCONSISTENCY_DETECTED);
    ASSERT_TRUE(origin_->awaitDumpAfter(originDumps));
    EXPECT_EQ(before, readKey(kTarget));

    const auto probe = createThriftValue(1, kRelay, "relay still publishes");
    const auto probeResult = publish(kHealthyProbe, probe, {kRelay});
    ASSERT_TRUE(probeResult.noMergeReasons()->empty());
    EXPECT_EQ(std::optional{probe}, readKey(kHealthyProbe));
    ASSERT_NO_FATAL_FAILURE(publishMarker(kPending));
    ASSERT_TRUE(relay_->awaitDelivery(kPending));
    EXPECT_EQ(std::size_t{0}, origin_->delivery(kPending).count);
    EXPECT_EQ(relayDumps, relay_->dumpCount());

    origin_->releaseReplies();
    ASSERT_TRUE(origin_->awaitDelivery(kPending));
    ASSERT_TRUE(awaitBothInitialized());
    const auto after = readKey(kTarget);
    ASSERT_TRUE(after.has_value());
    EXPECT_EQ(*correct.version(), *after->version());
    EXPECT_EQ(*correct.originatorId(), *after->originatorId());
    EXPECT_EQ(correct.value(), after->value());
  }

  OpenrE2eLab lab_{kDut};
  std::shared_ptr<ObservedKvPeer> origin_{
      std::make_shared<ObservedKvPeer>(kOrigin)};
  std::shared_ptr<ObservedKvPeer> relay_{
      std::make_shared<ObservedKvPeer>(kRelay)};
  folly::EventBase evb_;
  std::unique_ptr<KvClient> dut_;
};

TEST_F(KvStoreOriginatorResyncE2ETest, MissingValueResyncsOnlyForOriginator) {
  runMismatch(Mismatch::MissingValue);
}

TEST_F(
    KvStoreOriginatorResyncE2ETest, DifferentVersionResyncsOnlyForOriginator) {
  runMismatch(Mismatch::DataVersion);
}

TEST_F(
    KvStoreOriginatorResyncE2ETest,
    DifferentOriginatorResyncsOnlyForOriginator) {
  runMismatch(Mismatch::OriginatorId);
}

TEST_F(KvStoreOriginatorResyncE2ETest, DropsPublicationThatReturnsToDut) {
  const auto retained = relay_->getKvStore();
  ASSERT_TRUE(retained.contains(kBaseline));
  const auto value = readKey(kBaseline);
  ASSERT_TRUE(value.has_value());
  const auto originBefore = origin_->delivery(kBaseline).count;
  auto delivered = relay_->delivery(kBaseline);
  ASSERT_EQ(std::vector<std::string>{kDut}, delivered.path);
  delivered.path.emplace_back(kRelay);
  expectRejected(
      publish(kBaseline, retained.at(kBaseline), delivered.path),
      kBaseline,
      Reason::LOOP_DETECTED);
  ASSERT_NO_FATAL_FAILURE(publishMarker(kLoopBarrier));
  ASSERT_TRUE(origin_->awaitDelivery(kLoopBarrier));
  ASSERT_TRUE(relay_->awaitDelivery(kLoopBarrier));
  EXPECT_EQ(originBefore, origin_->delivery(kBaseline).count);
  EXPECT_EQ(delivered.count, relay_->delivery(kBaseline).count);
  EXPECT_EQ(value, readKey(kBaseline));
}

} // namespace
} // namespace openr::e2e
