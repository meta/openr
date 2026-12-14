/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/Constants.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {
using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
constexpr auto kTimeout = 15s;
constexpr int kRpcTimeoutMs = 5000;
constexpr char kA[] = "A";
constexpr char kB[] = "B";
constexpr char kPeerA[] = "peer-a";
constexpr char kPeerB[] = "peer-b";
constexpr char kRefresh[] = "2001:db8:a:1::/64";
constexpr char kExpire[] = "2001:db8:a:2::/64";
constexpr char kControl[] = "2001:db8:b:1::/64";
constexpr char kMarker[] = "queue:marker";
constexpr char kPrime[] = "queue:prime";
constexpr auto kFiniteTtl = 5000;
constexpr auto kRefreshedTtl = 60000;

Topology
makeTopology(std::uint16_t& port) {
  NodeOptions dut;
  dut.areas = {kA, kB};
  dut.customizeConfig = [&port](thrift::OpenrConfig& config) {
    config.enable_openr_queue_coalescing() = true;
    config.enable_ctrl_thrift_server_limits() = false;
    port = static_cast<std::uint16_t>(
        *config.thrift_server()->kvstore_peer_port());
  };
  LinkOptions a;
  a.area = kA;
  LinkOptions b;
  b.area = kB;
  return TopologyBuilder{"dispatcher-backlog"}
      .realNode("dut", dut)
      .syntheticNode(kPeerA, NodeOptions{.areas = {kA}})
      .syntheticNode(kPeerB, NodeOptions{.areas = {kB}})
      .link("dut", kPeerA, a)
      .link("dut", kPeerB, b)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

std::pair<std::string, thrift::Value>
route(const char* cidr, std::int64_t version, std::int64_t ttl) {
  auto prefix = createPrefixEntry(toIpPrefix(cidr));
  prefix.tags() = {"version-" + std::to_string(version)};
  const auto [key, db] = createPrefixKeyAndDb(kPeerA, prefix, kA);
  return {
      key.getPrefixKeyV2(),
      createThriftValue(
          version,
          kPeerA,
          apache::thrift::CompactSerializer::serialize<std::string>(db),
          ttl)};
}

void
publish(KvClient& wire, thrift::KeyVals keys) {
  thrift::KeySetParams params;
  params.keyVals() = std::move(keys);
  params.nodeIds() = {kPeerA};
  params.senderId() = kPeerA;
  thrift::SetKeyValsResult result;
  wire.sync_setKvStoreKeyValues(result, params, kA);
  EXPECT_TRUE(result.noMergeReasons()->empty());
}

class Subscriber {
 public:
  explicit Subscriber(std::uint16_t port) : port_(port) {}
  ~Subscriber() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this] {
      stream_.reset();
      client_.reset();
    });
  }

  folly::coro::Task<void>
  subscribe() {
    co_await co_withExecutor(thread_.getEventBase(), open());
  }

  folly::coro::Task<std::vector<thrift::Publication>>
  throughMarker() {
    co_return co_await co_withExecutor(
        thread_.getEventBase(),
        folly::coro::timeout(readThroughMarker(), kTimeout));
  }

 private:
  folly::coro::Task<void>
  open() {
    client_.emplace(connect(*thread_.getEventBase(), port_));
    thrift::KeyDumpParams filter;
    filter.ignoreTtl() = false;
    const std::set<std::string> areas{kA};
    auto reply =
        co_await client_->co_subscribeAndGetAreaKvStores(filter, areas);
    stream_.emplace(std::move(reply.stream).toAsyncGenerator());
  }

  folly::coro::Task<std::vector<thrift::Publication>>
  readThroughMarker() {
    std::vector<thrift::Publication> publications;
    while (auto next = co_await stream_->next()) {
      const bool marker = next->keyVals()->contains(kMarker);
      publications.push_back(std::move(*next));
      if (marker) {
        co_return publications;
      }
    }
    throw std::runtime_error("OpenrCtrl missed the post-drain marker");
  }

  const std::uint16_t port_;
  folly::ScopedEventBaseThread thread_;
  std::optional<CtrlClient> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::Publication&&>> stream_;
};

void
expectAcceptedWrite(
    OpenrE2eLab& lab, const char* prefix, std::string_view method) {
  const auto deadline = Clock::now() + kTimeout;
  while (Clock::now() < deadline) {
    auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()));
    ASSERT_TRUE(call) << "FibService missed " << method << " for " << prefix;
    if (call->method == method &&
        std::ranges::find(call->prefixes, prefix) != call->prefixes.end()) {
      EXPECT_TRUE(call->accepted);
      if (method == "deleteUnicastRoutes") {
        EXPECT_EQ(std::vector<std::string>{prefix}, call->prefixes);
      }
      return;
    }
  }
  FAIL() << "FibService missed " << method << " for " << prefix;
}

CO_TEST(DispatcherBacklogE2ETest, RetainsRefreshPayloadAndDeliversExpiry_WB) {
  std::uint16_t kvPort = 0;
  OpenrE2eLab lab{makeTopology(kvPort)};
  lab.start();
  CO_ASSERT_NE(0, kvPort);
  CO_ASSERT_TRUE(lab.awaitAdjacency(kPeerA, /*isUp=*/true, kTimeout));
  CO_ASSERT_TRUE(lab.awaitAdjacency(kPeerB, /*isUp=*/true, kTimeout));
  PrefixOptions areaB;
  areaB.area = kB;
  lab.advertisePrefix(kPeerB, kControl, areaB);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kPeerB}, kTimeout));
  folly::EventBase evb;
  KvClient wire{connect(evb, kvPort)};
  const auto [expiryKey, finite] = route(kExpire, /*version=*/1, 20'000);
  publish(wire, {{expiryKey, finite}});
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kExpire, {kPeerA}, kTimeout));
  Subscriber ctrl{lab.controlPort()};
  co_await ctrl.subscribe();
  lab.startFibServiceObservation();

  const auto [refreshKey, full] = route(kRefresh, /*version=*/1, 12'000);
  auto refresh = full;
  refresh.value().reset();
  refresh.hash().reset();
  refresh.ttl() = kRefreshedTtl;
  refresh.ttlVersion() = 1;
  const auto [pendingKey, pending] = route(kExpire, /*version=*/2, kFiniteTtl);
  CO_ASSERT_EQ(expiryKey, pendingKey);
  auto pause = lab.holdControlPublicationReaderForTest(kTimeout);
  // Wake a waiting reader before publishing the two pending updates.
  publish(
      wire,
      {{kPrime,
        createThriftValue(1, kPeerA, "prime", Constants::kTtlInfinity)}});
  publish(wire, {{refreshKey, full}, {pendingKey, pending}});
  publish(wire, {{refreshKey, refresh}});
  expectAcceptedWrite(lab, kRefresh, "addUnicastRoutes");
  expectAcceptedWrite(lab, kExpire, "deleteUnicastRoutes");
  CO_ASSERT_FALSE(testing::Test::HasFatalFailure());
  pause.reset();

  publish(
      wire,
      {{kMarker,
        createThriftValue(1, kPeerA, "post-drain", Constants::kTtlInfinity)}});
  const auto pubs = co_await ctrl.throughMarker();
  int refreshPubs = 0;
  bool combined = false;
  for (const auto& pub : pubs) {
    EXPECT_EQ(kA, *pub.area());
    if (const auto stale = pub.keyVals()->find(expiryKey);
        stale != pub.keyVals()->end()) {
      EXPECT_EQ(1, *stale->second.version()) << "Pending version 2 must expire";
    }
    if (const auto it = pub.keyVals()->find(refreshKey);
        it != pub.keyVals()->end()) {
      ++refreshPubs;
      const auto& value = it->second;
      EXPECT_EQ(*full.version(), *value.version());
      EXPECT_EQ(kPeerA, *value.originatorId());
      EXPECT_EQ(1, *value.ttlVersion());
      EXPECT_EQ(full.value().to_optional(), value.value().to_optional());
      EXPECT_GT(*value.ttl(), 12'000);
      EXPECT_LE(*value.ttl(), kRefreshedTtl);
      combined = std::ranges::find(*pub.expiredKeys(), expiryKey) !=
          pub.expiredKeys()->end();
    }
  }
  EXPECT_EQ(1, refreshPubs);
  EXPECT_TRUE(combined)
      << "OpenrCtrl did not receive one merged payload and expiry";
  EXPECT_TRUE(lab.awaitRouteAbsent(kExpire, 0ms));

  const auto [replacementKey, replacement] =
      route(kExpire, /*version=*/3, Constants::kTtlInfinity);
  CO_ASSERT_EQ(expiryKey, replacementKey);
  publish(wire, {{replacementKey, replacement}});
  expectAcceptedWrite(lab, kExpire, "addUnicastRoutes");
  EXPECT_TRUE(lab.awaitProgrammedRoute(kExpire, {kPeerA}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kRefresh, {kPeerA}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kPeerB}, 0ms));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
