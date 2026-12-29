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

#include <folly/coro/Task.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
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
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr char kDut[] = "dut";
constexpr char kSource[] = "zz-source";
constexpr char kReceiver[] = "receiver";
constexpr char kArea[] = "0";
constexpr auto kTimeout = 20s;
constexpr auto kKeyTtl = 12000ms;
constexpr auto kTtlDecrement = 1ms;
constexpr auto kConflictTtl = 2000ms;
constexpr std::int64_t kConflictTtlVersion = 7;
constexpr int kRpcTimeoutMs = 5000;

thrift::KeyVals
reciprocalAdjacency(const std::string& peer, int index) {
  // Match the interfaces and addresses allocated by addPeer().
  const auto number = std::to_string(index);
  const auto adjacency = createAdjacency(
      kDut,
      "e2e-peer-" + number,
      "e2e-dut-" + number,
      "fe80::" + std::to_string(100 + index),
      "0.0.0.0",
      /*metric=*/1,
      /*adjLabel=*/10100 + index);
  const auto db = createAdjDb(
      peer,
      {adjacency},
      /*nodeLabel=*/50100 + index,
      /*overLoadBit=*/false,
      kArea);
  return {
      {"adj:" + peer,
       createThriftValue(
           1,
           peer,
           apache::thrift::CompactSerializer::serialize<std::string>(db))}};
}

class ReceivingPeer final : public FakeKvStoreHandler {
 public:
  ReceivingPeer()
      : FakeKvStoreHandler{
            kReceiver, reciprocalAdjacency(kReceiver, 2), kArea} {}

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    thrift::KeyVals received;
    if (*area == kArea && params->senderId().value_or("") == kDut) {
      received = *params->keyVals();
    }
    mergeReceivedKeyValues(*params, *area);
    const std::lock_guard lock{mutex_};
    for (auto& [key, value] : received) {
      events_.emplace_back(key, std::move(value));
    }
    changed_.notify_all();
    co_return;
  }

  std::size_t
  cursor() {
    const std::lock_guard lock{mutex_};
    return events_.size();
  }

  std::optional<thrift::Value>
  awaitValue(
      std::size_t from,
      const std::string& key,
      std::int64_t version,
      const std::string& originator,
      bool hasPayload = true,
      std::chrono::milliseconds timeout = kTimeout) {
    std::unique_lock lock{mutex_};
    std::optional<thrift::Value> result;
    changed_.wait_for(lock, timeout, [&] {
      for (; from < events_.size(); ++from) {
        const auto& [eventKey, value] = events_[from];
        if (eventKey == key && *value.version() == version &&
            *value.originatorId() == originator &&
            value.value().has_value() == hasPayload) {
          result = value;
          return true;
        }
      }
      return false;
    });
    return result;
  }

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<std::pair<std::string, thrift::Value>> events_;
};

void
expectDutTtl(const thrift::Value& value) {
  EXPECT_GT(*value.ttl(), (kKeyTtl - 1s).count());
  EXPECT_LE(*value.ttl(), (kKeyTtl - kTtlDecrement).count());
}

class SelfOriginConflictE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.addPeer(kSource, source_);
    lab_.addPeer(kReceiver, receiver_);
    lab_.startFibServiceObservation();
    lab_.start();
    const auto firstSync = lab_.awaitFibServiceCall(kTimeout);
    ASSERT_TRUE(firstSync);
    ASSERT_EQ("syncFib", firstSync->method);
    ASSERT_TRUE(firstSync->accepted);
    ASSERT_GT(peerPort_, 0);
    ctrl_ = connect<CtrlClient>(lab_.controlPort());
    ingress_ = connect<KvClient>(peerPort_);
  }

  template <class Client>
  std::unique_ptr<Client>
  connect(std::uint16_t port) {
    auto channel = apache::thrift::RocketClientChannel::newChannel(
        folly::AsyncSocket::newSocket(&evb_, "::1", port, kRpcTimeoutMs));
    channel->setTimeout(kRpcTimeoutMs);
    return std::make_unique<Client>(std::move(channel));
  }

  void
  sendAndExpectConflict(
      const std::string& key,
      std::int64_t version,
      const std::string& payload) {
    const auto from = receiver_->cursor();
    const auto value = createThriftValue(
        version, kSource, payload, kConflictTtl.count(), kConflictTtlVersion);
    source_->updateKey(key, value);
    thrift::KeySetParams params;
    params.keyVals() = {{key, value}};
    params.nodeIds() = {kSource};
    params.senderId() = kSource;
    thrift::SetKeyValsResult result;
    ingress_->sync_setKvStoreKeyValues(result, params, kArea);
    ASSERT_TRUE(result.noMergeReasons()->empty());

    const auto event = receiver_->awaitValue(from, key, version, kSource);
    ASSERT_TRUE(event) << key;
    EXPECT_EQ(std::optional{payload}, event->value().to_optional());
    EXPECT_EQ(kConflictTtlVersion, *event->ttlVersion());
    // A remote write to a locally owned key skips the TTL countdown.
    EXPECT_EQ(kConflictTtl.count(), *event->ttl());
  }

  void
  expectDutValue(
      std::size_t from,
      const std::string& key,
      std::int64_t version,
      const std::string& payload) {
    const auto event = receiver_->awaitValue(from, key, version, kDut);
    ASSERT_TRUE(event) << key << " version " << version;
    EXPECT_EQ(std::optional{payload}, event->value().to_optional());
    EXPECT_EQ(0, *event->ttlVersion());
    expectDutTtl(*event);
  }

  void
  expectControlRefresh(
      std::size_t from, const std::string& key, const std::string& payload) {
    const auto refresh =
        receiver_->awaitValue(from, key, 1, kDut, /*hasPayload=*/false);
    ASSERT_TRUE(refresh) << key;
    EXPECT_GT(*refresh->ttlVersion(), 0);
    expectDutTtl(*refresh);
    const auto stored = receiver_->getKvStore();
    ASSERT_TRUE(stored.contains(key));
    EXPECT_EQ(std::optional{payload}, stored.at(key).value().to_optional());
  }

  std::uint16_t peerPort_{0};
  std::shared_ptr<FakeKvStoreHandler> source_{
      std::make_shared<FakeKvStoreHandler>(
          kSource, reciprocalAdjacency(kSource, 1), kArea)};
  std::shared_ptr<ReceivingPeer> receiver_{std::make_shared<ReceivingPeer>()};
  OpenrE2eLab lab_{
      kDut, [this](thrift::OpenrConfig& config) {
        peerPort_ = config.thrift_server()->kvstore_peer_port().value();
        config.kvstore_config()->key_ttl_ms() = kKeyTtl.count();
        config.kvstore_config()->ttl_decrement_ms() = kTtlDecrement.count();
      }};
  folly::EventBase evb_;
  std::unique_ptr<CtrlClient> ctrl_;
  std::unique_ptr<KvClient> ingress_;
};

TEST_F(SelfOriginConflictE2ETest, HigherAndEqualVersionsRestoreOwnedPrefix) {
  constexpr char kTarget[] = "2001:db8:d4::/64";
  constexpr char kControl[] = "2001:db8:d5::/64";
  const auto [key, live] =
      createPrefixKeyValue(kDut, 1, toIpPrefix(kTarget), kArea);
  const auto [controlKey, control] =
      createPrefixKeyValue(kDut, 1, toIpPrefix(kControl), kArea);
  const auto withdrawn =
      createPrefixKeyValue(
          kDut, 1, toIpPrefix(kTarget), kArea, /*withdraw=*/true)
          .second;
  const auto start = receiver_->cursor();
  lab_.advertiseLocalPrefix(kTarget);
  lab_.advertiseLocalPrefix(kControl);
  ASSERT_NO_FATAL_FAILURE(expectDutValue(start, key, 1, *live.value()));
  ASSERT_NO_FATAL_FAILURE(
      expectDutValue(start, controlKey, 1, *control.value()));

  // The second conflict ties the repaired version and zz-source sorts last.
  for (const std::int64_t version : {6, 7}) {
    SCOPED_TRACE(version);
    const auto from = receiver_->cursor();
    ASSERT_NO_FATAL_FAILURE(
        sendAndExpectConflict(key, version, *withdrawn.value()));
    ASSERT_NO_FATAL_FAILURE(
        expectDutValue(from, key, version + 1, *live.value()));
  }
  expectControlRefresh(receiver_->cursor(), controlKey, *control.value());
}

TEST_F(
    SelfOriginConflictE2ETest,
    PublicPersistRepairsConflictAndUnsetRetractsOnlyTarget) {
  constexpr char kKey[] = "e2e:self-origin:target";
  constexpr char kControl[] = "e2e:self-origin:control";
  constexpr char kLive[] = "target-live";
  constexpr char kControlLive[] = "control-live";
  constexpr char kStale[] = "target-stale";
  constexpr char kDeletion[] = "target-withdrawn";
  thrift::KeySetParams persist;
  persist.keyVals() = {
      {kKey, createThriftValue(1, kDut, kLive)},
      {kControl, createThriftValue(1, kDut, kControlLive)}};
  const auto start = receiver_->cursor();
  ctrl_->sync_persistSelfOriginatedKey(persist, kArea);
  ASSERT_NO_FATAL_FAILURE(expectDutValue(start, kKey, 1, kLive));
  ASSERT_NO_FATAL_FAILURE(expectDutValue(start, kControl, 1, kControlLive));

  const auto beforeConflict = receiver_->cursor();
  ASSERT_NO_FATAL_FAILURE(sendAndExpectConflict(kKey, 6, kStale));
  ASSERT_NO_FATAL_FAILURE(expectDutValue(beforeConflict, kKey, 7, kLive));

  thrift::KeySetParams unset;
  unset.keyVals() = {{kKey, createThriftValue(1, kDut, kDeletion)}};
  const auto beforeUnset = receiver_->cursor();
  ctrl_->sync_unsetSelfOriginatedKey(unset, kArea);
  ASSERT_NO_FATAL_FAILURE(expectDutValue(beforeUnset, kKey, 8, kDeletion));
  ASSERT_NO_FATAL_FAILURE(
      expectControlRefresh(receiver_->cursor(), kControl, kControlLive));
  EXPECT_FALSE(receiver_->awaitValue(
      beforeUnset, kKey, 8, kDut, /*hasPayload=*/false, /*timeout=*/0ms));
}

} // namespace
} // namespace openr::e2e
