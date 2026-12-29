/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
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
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 15s;
constexpr auto kDrainTtl = 7s;
constexpr char kArea[] = "0";
constexpr char kFabric[] = "bbf01.dfw1";
constexpr char kLeaf[] = "bbf01-ld001.dfw1";
constexpr char kControl[] = "bbf01-lc001.dfw1";
constexpr char kEdge[] = "eb01.rva1";
constexpr char kLeafIf[] = "e2e-dut-1";
constexpr char kEdgeIf[] = "e2e-peer-1";
constexpr char kFabricPrefix[] = "2001:db8:bbf::/48";
constexpr char kEdgePrefix[] = "2001:db8:eb::1/128";
constexpr char kAdj[] = "adj:bbf01.dfw1";
constexpr char kPrefix[] = "prefix:bbf01.dfw1:[2001:db8:bbf::/48]";
constexpr char kDrain[] = "drainStatus:bbf01.dfw1";
constexpr int32_t kBaseMetric = 10;
constexpr int32_t kIncrement = 25;

template <typename T>
T
decode(const thrift::Value& value) {
  apache::thrift::CompactSerializer serializer;
  return readThriftObjStr<T>(value.value().value(), serializer);
}

thrift::KeyVals
edgeKeys() {
  const auto reverse = createAdjacency(
      kFabric, kEdgeIf, kLeafIf, "fe80::101", "0.0.0.0", kBaseMetric, 0);
  const auto db =
      createAdjDb(kEdge, {reverse}, 0, /*overLoadBit=*/false, kArea);
  apache::thrift::CompactSerializer serializer;
  return {
      {std::string{"adj:"} + kEdge,
       createThriftValue(1, kEdge, writeThriftObjStr(db, serializer))}};
}

class EdgeObserver final : public FakeKvStoreHandler {
 public:
  EdgeObserver() : FakeKvStoreHandler(kEdge, edgeKeys(), kArea) {}

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    const bool relevant = *area == kArea &&
        (params->keyVals()->contains(kAdj) ||
         params->keyVals()->contains(kPrefix));
    mergeReceivedKeyValues(*params, *area);
    if (relevant) {
      {
        const std::lock_guard lock{mutex_};
        latest_ = getKvStore();
      }
      changed_.notify_one();
    }
    co_return;
  }

  std::optional<thrift::KeyVals>
  awaitProjection(
      int32_t increment,
      int64_t afterVersion,
      std::chrono::milliseconds timeout) {
    std::unique_lock lock{mutex_};
    if (!changed_.wait_for(lock, timeout, [&] {
          if (!latest_.contains(kAdj) || !latest_.contains(kPrefix)) {
            return false;
          }
          const auto& value = latest_.at(kAdj);
          if (*value.version() <= afterVersion || !value.value()) {
            return false;
          }
          const auto db = decode<thrift::AdjacencyDatabase>(value);
          return *db.nodeMetricIncrementVal() == increment;
        })) {
      return std::nullopt;
    }
    return latest_;
  }

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  thrift::KeyVals latest_;
};

void
configure(thrift::OpenrConfig& config) {
  thrift::FabricConfig fabric;
  fabric.fabric_name() = kFabric;
  fabric.fabric_prefixes() = {kFabricPrefix};
  fabric.fabric_leaf_regexes() = {R"(^bbf01-ld001\.dfw1$)"};
  fabric.fabric_control_regexes() = {R"(^bbf01-lc001\.dfw1$)"};
  config.fabric_config() = std::move(fabric);
  thrift::InterfaceMetricStatic metric;
  metric.interface_regexes() = {"^e2e-dut-1$"};
  metric.metric() = kBaseMetric;
  config.link_monitor_config()->static_interface_metrics() = {metric};
  // The reverse adjacency points at the fabric alias at startup.
  config.decision_config()->unblock_initial_routes_ms() = 2000;
  config.enable_rib_policy() = false;
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

void
expectEdge(const thrift::Value& value, int32_t increment) {
  EXPECT_EQ(kLeaf, *value.originatorId());
  const auto db = decode<thrift::AdjacencyDatabase>(value);
  EXPECT_EQ(kFabric, *db.thisNodeName());
  EXPECT_EQ(kArea, *db.area());
  EXPECT_EQ(increment, *db.nodeMetricIncrementVal());
  EXPECT_FALSE(*db.isOverloaded());
  ASSERT_EQ(1, db.adjacencies()->size());
  const auto& edge = db.adjacencies()->front();
  EXPECT_EQ(kEdge, *edge.otherNodeName());
  EXPECT_EQ(kLeafIf, *edge.ifName());
  EXPECT_EQ(kEdgeIf, *edge.otherIfName());
  EXPECT_EQ(folly::IPAddress{"fe80::201"}, toIPAddress(*edge.nextHopV6()));
  EXPECT_EQ(kBaseMetric + increment, *edge.metric());
  EXPECT_FALSE(*edge.isOverloaded());
}

void
expectStablePrefix(const thrift::Value& prior, const thrift::Value& current) {
  EXPECT_EQ(kLeaf, *current.originatorId());
  EXPECT_EQ(*prior.version(), *current.version());
  EXPECT_EQ(prior.value().to_optional(), current.value().to_optional());
}

folly::coro::movable_task<void>
expectDrainExpiry(
    folly::EventBase& evb,
    OpenrE2eLab& lab,
    uint16_t wirePort,
    EdgeObserver& edge,
    const thrift::KeyVals& baseline,
    int64_t& drainedVersion) {
  CtrlClient subscriber{connect(evb, lab.controlPort())};
  thrift::KeyDumpParams filter;
  filter.keys() = {R"(^drainStatus:bbf01\.dfw1$)"};
  const std::set<std::string> areas{kArea};
  auto subscription =
      co_await subscriber.co_subscribeAndGetAreaKvStores(filter, areas);
  CO_ASSERT_EQ(1, subscription.response.size());
  EXPECT_FALSE(subscription.response.front().keyVals()->contains(kDrain));
  auto reader = std::move(subscription.stream).toAsyncGenerator();

  thrift::InstanceDrainStatus status;
  status.nodeMetricIncrementVal() = kIncrement;
  status.isOverloaded() = false;
  apache::thrift::CompactSerializer serializer;
  const auto finite = createThriftValue(
      1,
      kControl,
      writeThriftObjStr(status, serializer),
      std::chrono::milliseconds{kDrainTtl}.count());
  thrift::KeySetParams params;
  params.keyVals() = {{kDrain, finite}};
  params.nodeIds() = {kControl};
  params.senderId() = kControl;
  KvClient wire{connect(evb, wirePort)};
  const auto result = co_await wire.co_setKvStoreKeyValues(params, kArea);
  CO_ASSERT_TRUE(result.noMergeReasons()->empty());
  const auto drained =
      edge.awaitProjection(kIncrement, *baseline.at(kAdj).version(), kDrainTtl);
  CO_ASSERT_TRUE(drained)
      << "Edge peer did not receive metric 35 before expiry";
  drainedVersion = *drained->at(kAdj).version();
  expectEdge(drained->at(kAdj), kIncrement);
  expectStablePrefix(baseline.at(kPrefix), drained->at(kPrefix));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kEdgePrefix, {kEdge}, 0ms));

  bool sawFinite = false;
  while (auto next = co_await reader.next()) {
    EXPECT_EQ(kArea, *next->area());
    if (next->keyVals()->contains(kDrain)) {
      const auto& value = next->keyVals()->at(kDrain);
      EXPECT_EQ(*finite.version(), *value.version());
      EXPECT_EQ(finite.value().to_optional(), value.value().to_optional());
      sawFinite = true;
    }
    const auto& expired = *next->expiredKeys();
    if (std::ranges::find(expired, kDrain) != expired.end()) {
      EXPECT_TRUE(sawFinite);
      co_return;
    }
  }
  ADD_FAILURE() << "OpenrCtrl did not receive the fabric drain expiry";
}

CO_TEST(
    BbfDrainExpiryE2ETest, FiniteDrainRestoresEdgeMetricAndKeepsVirtualPrefix) {
  uint16_t port{0};
  OpenrE2eLab lab{kLeaf, [&](thrift::OpenrConfig& config) {
                    configure(config);
                    port = static_cast<uint16_t>(
                        *config.thrift_server()->kvstore_peer_port());
                  }};
  auto edge = std::make_shared<EdgeObserver>();
  lab.addPeer(kEdge, edge);
  lab.start();
  lab.advertisePrefix(kEdge, kEdgePrefix);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kEdgePrefix, {kEdge}, kTimeout));
  const auto initial =
      edge->awaitProjection(/*increment=*/0, /*afterVersion=*/0, kTimeout);
  CO_ASSERT_TRUE(initial)
      << "Edge peer did not receive the baseline projection";
  expectEdge(initial->at(kAdj), /*increment=*/0);
  const auto prefix = decode<thrift::PrefixDatabase>(initial->at(kPrefix));
  EXPECT_EQ(kFabric, *prefix.thisNodeName());
  EXPECT_FALSE(*prefix.deletePrefix());
  CO_ASSERT_EQ(1, prefix.prefixEntries()->size());
  EXPECT_EQ(
      toIpPrefix(kFabricPrefix), *prefix.prefixEntries()->front().prefix());

  folly::ScopedEventBaseThread observer;
  auto& evb = *observer.getEventBase();
  int64_t drainedVersion{0};
  co_await co_withExecutor(
      &evb,
      folly::coro::timeout(
          expectDrainExpiry(evb, lab, port, *edge, *initial, drainedVersion),
          kTimeout));
  CO_ASSERT_GT(drainedVersion, *initial->at(kAdj).version());
  const auto recovered =
      edge->awaitProjection(/*increment=*/0, drainedVersion, kTimeout);
  CO_ASSERT_TRUE(recovered)
      << "Edge peer did not receive the restored metric 10";
  expectEdge(recovered->at(kAdj), /*increment=*/0);
  expectStablePrefix(initial->at(kPrefix), recovered->at(kPrefix));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kEdgePrefix, {kEdge}, 0ms));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
