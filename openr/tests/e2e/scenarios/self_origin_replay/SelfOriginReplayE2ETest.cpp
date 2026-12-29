/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>

#include <openr/common/LsdbTypes.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using KvStoreClient = apache::thrift::Client<thrift::KvStoreService>;

constexpr char kDut[] = "dut";
constexpr char kPeer[] = "replay-peer";
constexpr char kArea[] = "0";
constexpr char kTargetPrefix[] = "2001:db8:386::1/128";
constexpr char kControlPrefix[] = "2001:db8:386::2/128";
constexpr char kExpiryWitness[] = "e2e:self-origin-replay:expiry-witness";
constexpr auto kReadyTimeout = 30s;
constexpr auto kRpcTimeout = 5000ms;
constexpr auto kReplayTtl = 1500ms;
constexpr auto kWitnessTtl = 2500ms;
constexpr auto kObserveTimeout = 10s;

std::string
prefixKey(const std::string& prefix) {
  return PrefixKey(kDut, folly::IPAddress::createNetwork(prefix), kArea)
      .getPrefixKeyV2();
}

template <typename Client>
std::unique_ptr<Client>
connect(folly::EventBase& eventBase, uint16_t port) {
  auto socket = folly::AsyncSocket::newSocket(
      &eventBase, "::1", port, static_cast<uint32_t>(kRpcTimeout.count()));
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(static_cast<uint32_t>(kRpcTimeout.count()));
  return std::make_unique<Client>(std::move(channel));
}

thrift::KeyVals
readKeys(KvStoreClient& client, const std::vector<std::string>& keys) {
  thrift::Publication publication;
  client.sync_getKvStoreKeyValsArea(publication, keys, kArea);
  return std::move(*publication.keyVals());
}

void
expectSameOriginatedValue(
    const thrift::Value& expected, const thrift::Value& actual) {
  EXPECT_EQ(*expected.version(), *actual.version());
  EXPECT_EQ(*expected.originatorId(), *actual.originatorId());
  ASSERT_TRUE(expected.value().has_value());
  ASSERT_TRUE(actual.value().has_value());
  EXPECT_EQ(*expected.value(), *actual.value());
}

struct ObservedReplay {
  bool witnessExpired{false};
  bool targetExpired{false};
  bool controlExpired{false};
  bool correctiveRefresh{false};
  bool obsoleteVersionPublished{false};
};

/*
 * The witness expires after the replay would. It also checks that expiry
 * notifications reach this public stream.
 */
template <typename Generator>
folly::coro::movable_task<ObservedReplay>
observeReplay(
    Generator stream,
    const std::string& targetKey,
    const std::string& controlKey,
    const thrift::Value& replay,
    int64_t currentVersion) {
  ObservedReplay observed;
  while (auto publication = co_await stream.next()) {
    const auto& expiredKeys = *publication->expiredKeys();
    observed.targetExpired |=
        std::ranges::find(expiredKeys, targetKey) != expiredKeys.end();
    observed.controlExpired |=
        std::ranges::find(expiredKeys, controlKey) != expiredKeys.end();

    const auto& entries = *publication->keyVals();
    if (const auto it = entries.find(targetKey); it != entries.end()) {
      const auto& value = it->second;
      observed.obsoleteVersionPublished |= *value.version() < currentVersion;
      observed.correctiveRefresh |= *value.version() == currentVersion &&
          *value.originatorId() == kDut &&
          *value.ttlVersion() > *replay.ttlVersion() &&
          *value.ttl() > kWitnessTtl.count();
    }

    if (std::find(expiredKeys.begin(), expiredKeys.end(), kExpiryWitness) !=
        expiredKeys.end()) {
      observed.witnessExpired = true;
      break;
    }
  }
  co_return observed;
}

class SelfOriginReplayE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.addPeer(kPeer);
    lab_.start();
    ASSERT_TRUE(lab_.awaitAdjacency(kPeer, /*isUp=*/true, kReadyTimeout));
    ASSERT_NO_FATAL_FAILURE(advertiseAndAwait(kTargetPrefix));
    ASSERT_NO_FATAL_FAILURE(advertiseAndAwait(kControlPrefix));

    ctrl_ = connect<CtrlClient>(eventBase_, lab_.controlPort());
    thrift::OpenrConfig config;
    ctrl_->sync_getRunningConfigThrift(config);
    const auto port = config.thrift_server()->kvstore_peer_port().to_optional();
    ASSERT_TRUE(port.has_value());
    ASSERT_GT(*port, 0);
    ASSERT_LE(*port, std::numeric_limits<uint16_t>::max());
    ASSERT_GT(
        std::chrono::milliseconds{*config.kvstore_config()->key_ttl_ms()},
        4 * kObserveTimeout);
    dut_ = connect<KvStoreClient>(eventBase_, static_cast<uint16_t>(*port));

    thrift::PeersMap peers;
    dut_->sync_getKvStorePeersArea(peers, kArea);
    ASSERT_TRUE(peers.contains(kPeer));
    const auto& peer = peers.at(kPeer);
    ASSERT_EQ(thrift::KvStorePeerState::INITIALIZED, *peer.state());
    ASSERT_GT(*peer.ctrlPort(), 0);
    ASSERT_LE(*peer.ctrlPort(), std::numeric_limits<uint16_t>::max());
    peer_ = connect<KvStoreClient>(
        eventBase_, static_cast<uint16_t>(*peer.ctrlPort()));
  }

  void
  advertiseAndAwait(const std::string& prefix) {
    lab_.advertiseLocalPrefix(prefix);
    ASSERT_TRUE(lab_.awaitPeerPrefix(
        kPeer, prefix, /*isAdvertised=*/true, kReadyTimeout));
  }

  auto
  subscribe() {
    thrift::KeyDumpParams filter;
    filter.keys() = {"^prefix:", kExpiryWitness};
    filter.ignoreTtl() = false;
    apache::thrift::RpcOptions options;
    options.setTimeout(kRpcTimeout);
    return folly::coro::blockingWait(
        ctrl_->co_subscribeAndGetAreaKvStores(
            options, filter, std::set<std::string>{kArea}),
        &eventBase_);
  }

  thrift::SetKeyValsResult
  replayFromPeer(const thrift::Value& replay) {
    thrift::Value witness;
    witness.version() = 1;
    witness.originatorId() = kPeer;
    witness.value() = "expiry witness";
    witness.ttl() = kWitnessTtl.count();

    thrift::KeySetParams params;
    params.keyVals() = {{targetKey_, replay}, {kExpiryWitness, witness}};
    params.nodeIds() = std::vector<std::string>{kPeer};
    params.senderId() = kPeer;
    thrift::SetKeyValsResult result;
    dut_->sync_setKvStoreKeyValues(result, params, kArea);
    EXPECT_FALSE(result.noMergeReasons()->contains(kExpiryWitness));
    return result;
  }

  template <typename Stream>
  ObservedReplay
  observe(Stream stream, const thrift::Value& replay, int64_t currentVersion) {
    return folly::coro::blockingWait(
        folly::coro::timeout(
            observeReplay(
                std::move(stream).toAsyncGenerator(),
                targetKey_,
                controlKey_,
                replay,
                currentVersion),
            kObserveTimeout),
        &eventBase_);
  }

  void
  expectRetained(const thrift::KeyVals& initial) {
    const auto after =
        readKeys(*dut_, {targetKey_, controlKey_, kExpiryWitness});
    ASSERT_TRUE(after.contains(targetKey_));
    ASSERT_TRUE(after.contains(controlKey_));
    EXPECT_FALSE(after.contains(kExpiryWitness));
    expectSameOriginatedValue(initial.at(targetKey_), after.at(targetKey_));
    expectSameOriginatedValue(initial.at(controlKey_), after.at(controlKey_));
    EXPECT_TRUE(lab_.awaitPeerPrefix(
        kPeer, kTargetPrefix, /*isAdvertised=*/true, kRpcTimeout));
    EXPECT_TRUE(lab_.awaitPeerPrefix(
        kPeer, kControlPrefix, /*isAdvertised=*/true, kRpcTimeout));
  }

  OpenrE2eLab lab_{kDut};
  folly::EventBase eventBase_;
  std::unique_ptr<CtrlClient> ctrl_;
  std::unique_ptr<KvStoreClient> dut_;
  std::unique_ptr<KvStoreClient> peer_;
  const std::string targetKey_{prefixKey(kTargetPrefix)};
  const std::string controlKey_{prefixKey(kControlPrefix)};
};

/* S386116: Exercise the near-expiry replay on an established adjacency. This
 * case keeps the DUT running. */
TEST_F(SelfOriginReplayE2ETest, RefreshesMatchingSelfOriginatedPrefix) {
  auto subscription = subscribe();
  const auto retained = readKeys(*peer_, {targetKey_});
  const auto initial = readKeys(*dut_, {targetKey_, controlKey_});
  ASSERT_TRUE(retained.contains(targetKey_));
  ASSERT_TRUE(initial.contains(targetKey_));
  ASSERT_TRUE(initial.contains(controlKey_));
  ASSERT_NO_FATAL_FAILURE(expectSameOriginatedValue(
      initial.at(targetKey_), retained.at(targetKey_)));

  auto replay = retained.at(targetKey_);
  replay.ttl() = kReplayTtl.count();
  replay.ttlVersion() =
      std::max(*replay.ttlVersion(), *initial.at(targetKey_).ttlVersion()) + 1;
  const auto result = replayFromPeer(replay);
  ASSERT_TRUE(result.noMergeReasons()->empty());

  const auto observed = observe(
      std::move(subscription.stream),
      replay,
      *initial.at(targetKey_).version());
  EXPECT_TRUE(observed.witnessExpired);
  EXPECT_TRUE(observed.correctiveRefresh);
  EXPECT_FALSE(observed.targetExpired);
  EXPECT_FALSE(observed.controlExpired);
  expectRetained(initial);
}

TEST_F(SelfOriginReplayE2ETest, RejectsObsoleteSelfOriginatedPrefixVersion) {
  const auto retained = readKeys(*peer_, {targetKey_});
  ASSERT_TRUE(retained.contains(targetKey_));
  lab_.withdrawLocalPrefix(kTargetPrefix);
  ASSERT_TRUE(lab_.awaitPeerPrefix(
      kPeer, kTargetPrefix, /*isAdvertised=*/false, kReadyTimeout));
  ASSERT_NO_FATAL_FAILURE(advertiseAndAwait(kTargetPrefix));

  auto subscription = subscribe();
  const auto initial = readKeys(*dut_, {targetKey_, controlKey_});
  ASSERT_TRUE(initial.contains(targetKey_));
  ASSERT_TRUE(initial.contains(controlKey_));
  auto replay = retained.at(targetKey_);
  const auto currentVersion = *initial.at(targetKey_).version();
  ASSERT_LT(*replay.version(), currentVersion);
  ASSERT_TRUE(replay.value().has_value());
  replay.ttl() = kReplayTtl.count();
  replay.ttlVersion() =
      std::max(*replay.ttlVersion(), *initial.at(targetKey_).ttlVersion()) + 1;
  const auto result = replayFromPeer(replay);
  ASSERT_TRUE(result.noMergeReasons()->contains(targetKey_));
  EXPECT_EQ(
      thrift::KvStoreNoMergeReason::OLD_VERSION,
      result.noMergeReasons()->at(targetKey_));

  const auto observed =
      observe(std::move(subscription.stream), replay, currentVersion);
  EXPECT_TRUE(observed.witnessExpired);
  EXPECT_FALSE(observed.obsoleteVersionPublished);
  EXPECT_FALSE(observed.targetExpired);
  EXPECT_FALSE(observed.controlExpired);
  expectRetained(initial);
}

} // namespace
} // namespace openr::e2e
