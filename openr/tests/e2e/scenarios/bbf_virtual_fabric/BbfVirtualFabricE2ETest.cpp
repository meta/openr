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
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Constants.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 20s;
constexpr auto kObserve = 500ms;
constexpr char kArea[] = "0";
constexpr char kFabric[] = "bbf01.dfw1";
constexpr char kLeaf[] = "bbf01-ld001.dfw1";
constexpr char kSpine[] = "bbf01-sp002.dfw1";
constexpr char kControl[] = "bbf01-lc001.dfw1";
constexpr char kEb[] = "eb01.rva1";
constexpr char kLeafIf[] = "e2e-dut-1";
constexpr char kEbIf[] = "e2e-peer-1";
constexpr char kFabricPrefix[] = "2001:db8:bbf::/48";
constexpr char kEbPrefix[] = "2001:db8:eb::1/128";
constexpr char kFabricAdjKey[] = "adj:bbf01.dfw1";
constexpr char kFabricPrefixKey[] = "prefix:bbf01.dfw1:[2001:db8:bbf::/48]";
constexpr char kDrainKey[] = "drainStatus:bbf01.dfw1";
constexpr char kLeafAdjKey[] = "adj:bbf01-ld001.dfw1";
constexpr char kSpineAdjKey[] = "adj:bbf01-sp002.dfw1";
constexpr int32_t kExternalMetric = 10;

void
configureFabric(thrift::OpenrConfig& config) {
  thrift::FabricConfig fabric;
  fabric.fabric_name() = kFabric;
  fabric.fabric_prefixes() = {kFabricPrefix};
  fabric.fabric_leaf_regexes() = {R"(^bbf01-ld\d{3}\.dfw1$)"};
  fabric.fabric_spine_regexes() = {R"(^bbf01-sp\d{3}\.dfw1$)"};
  fabric.fabric_control_regexes() = {R"(^bbf01-lc\d{3}\.dfw1$)"};
  fabric.fabric_interface_regexes() = {R"(^Po[19]0[0-9]{3}$)"};
  config.fabric_config() = std::move(fabric);

  thrift::InterfaceMetricStatic metric;
  metric.interface_regexes() = {"^e2e-dut-1$"};
  metric.metric() = kExternalMetric + 1;
  config.link_monitor_config()->static_interface_metrics() = {
      std::move(metric)};
  // The EB reverse adjacency names the fabric alias in the initial LSDB.
  config.decision_config()->unblock_initial_routes_ms() = 2000;
  config.enable_rib_policy() = false;
}

template <typename T>
thrift::Value
keyValue(int64_t version, const char* origin, const T& value) {
  apache::thrift::CompactSerializer serializer;
  return createThriftValue(
      version,
      origin,
      writeThriftObjStr(value, serializer),
      Constants::kTtlInfinity);
}

std::shared_ptr<FakeKvStoreHandler>
makeExternalPeer() {
  // The first peer in the lab uses e2e-dut-1/e2e-peer-1 and these link-local
  // addresses.
  const auto reverse = createThriftAdjacency(
      kFabric,
      kEbIf,
      "fe80::101",
      "0.0.0.0",
      kExternalMetric,
      /*adjLabel=*/0,
      /*isOverloaded=*/false,
      /*rtt=*/0,
      /*timestamp=*/0,
      /*weight=*/1,
      kLeafIf);
  const auto db = createAdjDb(
      kEb, {reverse}, /*nodeLabel=*/0, /*overLoadBit=*/false, kArea);
  thrift::KeyVals initial{{std::string{"adj:"} + kEb, keyValue(1, kEb, db)}};
  return std::make_shared<FakeKvStoreHandler>(kEb, std::move(initial), kArea);
}

KvClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr auto kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

template <typename Predicate>
bool
awaitSnapshot(std::chrono::milliseconds timeout, Predicate ready) {
  const auto deadline = Clock::now() + timeout;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&evb]() noexcept { evb.terminateLoopSoon(); });
  while (!ready()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(20ms, remaining))) {
      throw std::runtime_error("Could not schedule EB KvStore observation");
    }
    evb.loopForever();
  }
  return true;
}

std::optional<thrift::PeerSpec>
getExternalPeer(KvClient& dut) {
  thrift::PeersMap peers;
  dut.sync_getKvStorePeersArea(peers, kArea);
  const auto it = peers.find(kEb);
  if (it == peers.end() ||
      *it->second.state() != thrift::KvStorePeerState::INITIALIZED) {
    return std::nullopt;
  }
  return it->second;
}

thrift::KeyVals
readExternal(KvClient& observer) {
  thrift::Publication reply;
  observer.sync_getKvStoreKeyValsArea(
      reply,
      {kFabricAdjKey, kFabricPrefixKey, kDrainKey, kLeafAdjKey, kSpineAdjKey},
      kArea);
  EXPECT_EQ(kArea, *reply.area());
  return std::move(*reply.keyVals());
}

void
publish(KvClient& dut, const char* key, thrift::Value value) {
  thrift::KeySetParams params;
  params.keyVals()->emplace(key, std::move(value));
  params.nodeIds() = {kControl};
  params.senderId() = kControl;
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, params, kArea);
  ASSERT_TRUE(result.noMergeReasons()->empty()) << key;
}

struct Projection {
  int32_t increment;
  bool overloaded;
};

void
expectProjection(
    KvClient& observer, Projection expected, int64_t& lastVersion) {
  apache::thrift::CompactSerializer serializer;
  thrift::AdjacencyDatabase db;
  std::optional<thrift::Value> value;
  ASSERT_TRUE(awaitSnapshot(kTimeout, [&] {
    const auto keys = readExternal(observer);
    const auto it = keys.find(kFabricAdjKey);
    if (it == keys.end() || *it->second.version() <= lastVersion ||
        !it->second.value().has_value()) {
      return false;
    }
    db = readThriftObjStr<thrift::AdjacencyDatabase>(
        *it->second.value(), serializer);
    if (*db.nodeMetricIncrementVal() != expected.increment ||
        *db.isOverloaded() != expected.overloaded ||
        (db.adjacencies()->size() == 1 &&
         *db.adjacencies()->front().metric() !=
             kExternalMetric + expected.increment)) {
      return false;
    }
    value = it->second;
    return true;
  })) << "EB must receive a new fabric adjacency version with the requested drain state";

  lastVersion = *value->version();
  EXPECT_EQ(kLeaf, *value->originatorId());
  EXPECT_EQ(kFabric, *db.thisNodeName());
  EXPECT_EQ(kArea, *db.area());
  ASSERT_EQ(1, db.adjacencies()->size());
  const auto& edge = db.adjacencies()->front();
  EXPECT_EQ(kEb, *edge.otherNodeName());
  EXPECT_EQ(kLeafIf, *edge.ifName());
  EXPECT_EQ(kEbIf, *edge.otherIfName());
  EXPECT_EQ(folly::IPAddress{"fe80::201"}, toIPAddress(*edge.nextHopV6()));
  EXPECT_EQ(kExternalMetric + expected.increment, *edge.metric());
  EXPECT_FALSE(*edge.isOverloaded());
}

TEST(BbfVirtualFabricE2ETest, ProjectsInstanceDrainToExternalEb) {
  uint16_t port{0};
  OpenrE2eLab lab{kLeaf, [&](thrift::OpenrConfig& config) {
                    configureFabric(config);
                    port = static_cast<uint16_t>(
                        *config.thrift_server()->kvstore_peer_port());
                  }};
  lab.addPeer(kEb, makeExternalPeer());
  lab.start();
  ASSERT_NE(0, port);

  folly::EventBase evb;
  auto dut = connect(evb, port);
  std::optional<thrift::PeerSpec> peer;
  ASSERT_TRUE(awaitSnapshot(kTimeout, [&] {
    peer = getExternalPeer(dut);
    return peer.has_value();
  }));
  ASSERT_EQ("::1", *peer->peerAddr());
  ASSERT_GT(*peer->ctrlPort(), 0);
  ASSERT_LE(*peer->ctrlPort(), std::numeric_limits<uint16_t>::max());
  auto eb = connect(evb, static_cast<uint16_t>(*peer->ctrlPort()));

  lab.advertisePrefix(kEb, kEbPrefix);
  ASSERT_TRUE(awaitSnapshot(kTimeout, [&] {
    return lab.awaitProgrammedRoute(kEbPrefix, {kEb}, 0ms);
  })) << "The EB reverse adjacency must resolve from the alias to the real leaf";
  // Trigger a leaf publication after the reciprocal adjacency is usable.
  lab.setLinkMetric(kEb, kExternalMetric);
  int64_t version{0};
  ASSERT_NO_FATAL_FAILURE(expectProjection(eb, {0, false}, version));
  thrift::KeyVals initial;
  ASSERT_TRUE(awaitSnapshot(kTimeout, [&] {
    initial = readExternal(eb);
    return initial.contains(kFabricAdjKey) &&
        initial.contains(kFabricPrefixKey);
  }));
  const auto& prefix = initial.at(kFabricPrefixKey);
  ASSERT_TRUE(prefix.value().has_value());
  EXPECT_EQ(kLeaf, *prefix.originatorId());
  apache::thrift::CompactSerializer serializer;
  const auto prefixDb =
      readThriftObjStr<thrift::PrefixDatabase>(*prefix.value(), serializer);
  EXPECT_EQ(kFabric, *prefixDb.thisNodeName());
  EXPECT_FALSE(*prefixDb.deletePrefix());
  ASSERT_EQ(1, prefixDb.prefixEntries()->size());
  EXPECT_EQ(
      folly::IPAddress::createNetwork(kFabricPrefix),
      toIPNetwork(*prefixDb.prefixEntries()->front().prefix()));

  // A higher-named spine with no links is ineligible. No spine process runs
  // here.
  const auto disconnectedSpine =
      createAdjDb(kSpine, {}, 0, /*overLoadBit=*/false, kArea);
  ASSERT_NO_FATAL_FAILURE(
      publish(dut, kSpineAdjKey, keyValue(1, kSpine, disconnectedSpine)));
  const auto baselineVersion = *initial.at(kFabricAdjKey).version();
  version = std::max(version, baselineVersion);

  int64_t drainVersion{0};
  for (const auto expected :
       {Projection{25, false}, Projection{0, true}, Projection{0, false}}) {
    SCOPED_TRACE(++drainVersion);
    thrift::InstanceDrainStatus status;
    status.nodeMetricIncrementVal() = expected.increment;
    status.isOverloaded() = expected.overloaded;
    ASSERT_NO_FATAL_FAILURE(
        publish(dut, kDrainKey, keyValue(drainVersion, kControl, status)));
    ASSERT_NO_FATAL_FAILURE(expectProjection(eb, expected, version));
    EXPECT_TRUE(lab.awaitProgrammedRoute(kEbPrefix, {kEb}, 0ms));
    const auto keys = readExternal(eb);
    ASSERT_TRUE(keys.contains(kFabricPrefixKey));
    const auto& current = keys.at(kFabricPrefixKey);
    EXPECT_EQ(*prefix.version(), *current.version());
    ASSERT_TRUE(current.value().has_value());
    EXPECT_EQ(*prefix.value(), *current.value());
  }

  EXPECT_FALSE(awaitSnapshot(kObserve, [&] {
    const auto keys = readExternal(eb);
    return keys.contains(kDrainKey) || keys.contains(kLeafAdjKey) ||
        keys.contains(kSpineAdjKey);
  })) << "EB must receive only the projection, not BBF-only state";
}

} // namespace
} // namespace openr::e2e
