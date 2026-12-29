/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/Task.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/config/Config.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/tests/e2e/OpenrE2eConfig.h>
#include <openr/tests/e2e/OpenrKvStoreService.h>
#include <openr/tests/e2e/OpenrModuleGraph.h>
#include <openr/tests/e2e/OpenrQueueBundle.h>
#include <openr/tests/e2e/SyntheticPeer.h>
#include <openr/tests/e2e/TestPlatform.h>
#include <openr/tests/mocks/MockIoProvider.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;
using NextHop = std::pair<std::string, std::string>;
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "parallel-peer";
constexpr char kArea[] = "0";
constexpr char kTarget[] = "2001:db8:217::/64";
constexpr char kLive[] = "e2e:parallel:standby-cut";
constexpr char kIsolated[] = "e2e:parallel:isolated";
constexpr auto kTimeout = 20s;

struct Link {
  const char* dutIf;
  const char* peerIf;
  int dutIndex;
  int peerIndex;
  const char* dutV6;
  const char* peerV6;
};

constexpr Link kA{"dut-a", "peer-a", 102, 103, "fe80::101", "fe80::201"};
constexpr Link kB{"dut-b", "peer-b", 104, 105, "fe80::102", "fe80::202"};

thrift::KeyVals
seedKeys() {
  std::vector<thrift::Adjacency> reverse;
  for (const auto& link : {kA, kB}) {
    reverse.push_back(createThriftAdjacency(
        kDut,
        link.peerIf,
        link.dutV6,
        "0.0.0.0",
        /*metric=*/1,
        /*adjLabel=*/0,
        /*isOverloaded=*/false,
        /*rtt=*/0,
        /*timestamp=*/0,
        /*weight=*/1,
        link.dutIf));
  }
  const auto db = createAdjDb(
      kPeer, reverse, /*nodeLabel=*/0, /*overLoadBit=*/false, kArea);
  const auto payload =
      apache::thrift::CompactSerializer::serialize<std::string>(db);
  return {
      {std::string{"adj:"} + kPeer, createThriftValue(1, kPeer, payload)},
      createPrefixKeyValue(kPeer, /*version=*/1, toIpPrefix(kTarget), kArea)};
}

class ObservedStore final : public FakeKvStoreHandler {
 public:
  explicit ObservedStore(const thrift::KeyVals& keys)
      : FakeKvStoreHandler(kPeer, keys, kArea) {}

  struct FullSync {
    bool hashedIsolatedKey;
  };

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override {
    if (*area == kArea && filter->senderId().value_or("") == kDut &&
        filter->keys()->empty() && filter->keyValHashes().has_value()) {
      const auto& hashes = *filter->keyValHashes();
      const auto key = hashes.find(kIsolated);
      std::lock_guard lock{mutex_};
      fullSyncs_.push_back({key != hashes.end() && !key->second.value()});
    }
    co_return makeFilteredPublication(*filter, *area);
  }

  std::vector<FullSync>
  fullSyncs() const {
    std::lock_guard lock{mutex_};
    return fullSyncs_;
  }

  bool
  hasExactKey(const char* key, const thrift::Value& value) const {
    const auto keys = getKvStore();
    const auto it = keys.find(key);
    return it != keys.end() && it->second == value;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<FullSync> fullSyncs_;
};

struct Endpoint {
  Endpoint(
      const Link& link,
      const thrift::KeyVals& seed,
      uint16_t dutPort,
      const std::shared_ptr<MockIoProvider>& io)
      : link{link},
        store{std::make_shared<ObservedStore>(seed)},
        spark{SyntheticPeerConfig{
            .nodeName = kDut,
            .peerName = kPeer,
            .dutIfName = link.dutIf,
            .peerIfName = link.peerIf,
            .dutIfIndex = link.dutIndex,
            .peerIfIndex = link.peerIndex,
            .dutV6Address = link.dutV6,
            .peerV6Address = link.peerV6,
            .dutKvStorePort = dutPort,
            .ioProvider = io,
            .area = kArea,
            .initialKeyVals = {},
            .transportIfName = link.peerIf,
            .kvStoreHandler = store}} {}

  const Link& link;
  std::shared_ptr<ObservedStore> store;
  SyntheticPeer spark;
  bool up{false};
  bool addressConfigured{false};
};

template <typename Predicate>
bool
awaitSnapshot(Predicate ready) {
  const auto deadline = Clock::now() + kTimeout;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&evb]() noexcept { evb.terminateLoopSoon(); });
  for (;;) {
    if (ready()) {
      return true;
    }
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(20ms, remaining))) {
      throw std::runtime_error("Unable to schedule parallel-link observation");
    }
    evb.loopForever();
  }
}

class ParallelSparkPeerE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    io_->addIfNameIfIndex(
        {{kA.dutIf, kA.dutIndex},
         {kA.peerIf, kA.peerIndex},
         {kB.dutIf, kB.dutIndex},
         {kB.peerIf, kB.peerIndex}});
    platform_.start();
    a_.spark.start();
    b_.spark.start();
    auto config = makeOpenrE2eConfig(
        kDut, platform_.fibPort(), kv_.port(), platform_.persistentStorePath());
    config.enable_rib_policy() = false;
    graph_ = std::make_unique<OpenrModuleGraph>(
        std::make_shared<Config>(std::move(config)),
        queues_,
        platform_,
        kv_,
        io_,
        /*manageIoProvider=*/true);
    graph_->start();
    constexpr int kRpcTimeoutMs = 2000;
    auto channel = apache::thrift::RocketClientChannel::newChannel(
        folly::AsyncSocket::newSocket(
            &evb_, "::1", graph_->controlPort(), kRpcTimeoutMs));
    channel->setTimeout(kRpcTimeoutMs);
    ctrl_ = std::make_unique<Ctrl>(std::move(channel));
  }

  void
  TearDown() override {
    ctrl_.reset();
    a_.spark.stopSpark();
    b_.spark.stopSpark();
    graph_.reset();
  }

  void
  setLink(Endpoint& endpoint, bool up) {
    endpoint.spark.setOperational(up);
    endpoint.up = up;
    ConnectedIfPairs links;
    for (const auto* ep : {&a_, &b_}) {
      if (ep->up) {
        links[ep->link.dutIf].emplace_back(ep->link.peerIf, 0);
        links[ep->link.peerIf].emplace_back(ep->link.dutIf, 0);
      }
    }
    io_->setConnectedPairs(std::move(links));
    const auto& link = endpoint.link;
    platform_.setLink(link.dutIf, link.dutIndex, up);
    if (up && !std::exchange(endpoint.addressConfigured, true)) {
      platform_.setAddress(link.dutIf, std::string{link.dutV6} + "/64", true);
    }
  }

  bool
  selectedPortIs(std::optional<uint16_t> port) {
    thrift::PeersMap peers;
    ctrl_->sync_getKvStorePeersArea(peers, kArea);
    if (!port) {
      return peers.empty();
    }
    const auto peer = peers.find(kPeer);
    return peers.size() == 1 && peer != peers.end() &&
        *peer->second.ctrlPort() == *port &&
        *peer->second.state() == thrift::KvStorePeerState::INITIALIZED;
  }

  bool
  awaitForwarding(std::optional<uint16_t> port, std::vector<NextHop> expected) {
    const auto target = folly::IPAddress::createNetwork(kTarget);
    std::ranges::sort(expected);
    return awaitSnapshot([&] {
      const auto routes = platform_.fibRoutes();
      const auto route = std::ranges::find_if(routes, [&](const auto& entry) {
        return toIPNetwork(*entry.dest()) == target;
      });
      if (expected.empty()) {
        return route == routes.end() && selectedPortIs(port);
      }
      if (route == routes.end()) {
        return false;
      }
      std::vector<NextHop> actual;
      for (const auto& hop : *route->nextHops()) {
        actual.emplace_back(
            hop.address()->ifName().value_or(""), toString(*hop.address()));
      }
      std::ranges::sort(actual);
      return actual == expected && selectedPortIs(port);
    });
  }

  void
  publish(const char* key, const thrift::Value& value) {
    thrift::KeySetParams params;
    params.keyVals()->emplace(key, value);
    thrift::SetKeyValsResult result;
    ctrl_->sync_setKvStoreKeyValues(result, params, kArea);
    ASSERT_TRUE(result.noMergeReasons()->empty());
  }

  OpenrQueueBundle queues_;
  TestPlatform platform_{kDut, queues_.netlinkEvents};
  OpenrKvStoreService kv_;
  std::shared_ptr<MockIoProvider> io_{std::make_shared<MockIoProvider>()};
  thrift::KeyVals seed_{seedKeys()};
  Endpoint a_{kA, seed_, kv_.port(), io_};
  Endpoint b_{kB, seed_, kv_.port(), io_};
  std::unique_ptr<OpenrModuleGraph> graph_;
  folly::EventBase evb_;
  std::unique_ptr<Ctrl> ctrl_;
};

TEST_F(ParallelSparkPeerE2ETest, StandbyLossActiveHandoffAndLastLinkRecovery) {
  const auto aPort = a_.spark.kvStorePort();
  const auto bPort = b_.spark.kvStorePort();
  ASSERT_NE(aPort, bPort);
  const NextHop viaA{kA.dutIf, kA.peerV6};
  const NextHop viaB{kB.dutIf, kB.peerV6};

  setLink(a_, /*up=*/true);
  ASSERT_TRUE(awaitForwarding(aPort, {viaA})) << "initial A";
  ASSERT_FALSE(a_.store->fullSyncs().empty());
  const auto aSyncs = a_.store->fullSyncs().size();
  setLink(b_, /*up=*/true);
  ASSERT_TRUE(awaitForwarding(aPort, {viaA, viaB})) << "initial ECMP";

  setLink(b_, /*up=*/false);
  ASSERT_TRUE(awaitForwarding(aPort, {viaA})) << "standby B cut";
  const auto live = createThriftValue(1, kDut, "standby removed");
  ASSERT_NO_FATAL_FAILURE(publish(kLive, live));
  ASSERT_TRUE(
      awaitSnapshot([&] { return a_.store->hasExactKey(kLive, live); }));
  EXPECT_TRUE(selectedPortIs(aPort));
  EXPECT_EQ(aSyncs, a_.store->fullSyncs().size());
  EXPECT_TRUE(b_.store->fullSyncs().empty());
  EXPECT_FALSE(b_.store->getKvStore().contains(kLive));

  setLink(b_, /*up=*/true);
  ASSERT_TRUE(awaitForwarding(aPort, {viaA, viaB})) << "restored ECMP";
  ASSERT_TRUE(b_.store->fullSyncs().empty());
  setLink(a_, /*up=*/false);
  ASSERT_TRUE(awaitForwarding(bPort, {viaB})) << "active A cut";
  ASSERT_FALSE(b_.store->fullSyncs().empty());

  setLink(b_, /*up=*/false);
  ASSERT_TRUE(awaitForwarding(std::nullopt, {})) << "last link cut";
  const auto bSyncs = b_.store->fullSyncs().size();
  const auto isolated = createThriftValue(1, kDut, "written with no links");
  ASSERT_NO_FATAL_FAILURE(publish(kIsolated, isolated));
  ASSERT_FALSE(b_.store->getKvStore().contains(kIsolated));

  setLink(b_, /*up=*/true);
  ASSERT_TRUE(awaitForwarding(bPort, {viaB})) << "last link restored";
  const auto after = b_.store->fullSyncs();
  ASSERT_GT(after.size(), bSyncs);
  EXPECT_TRUE(
      std::ranges::any_of(
          after.begin() + bSyncs,
          after.end(),
          &ObservedStore::FullSync::hashedIsolatedKey));
  EXPECT_TRUE(awaitSnapshot(
      [&] { return b_.store->hasExactKey(kIsolated, isolated); }));
}

} // namespace
} // namespace openr::e2e
