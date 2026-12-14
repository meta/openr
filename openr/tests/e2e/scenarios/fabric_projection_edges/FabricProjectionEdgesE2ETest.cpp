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
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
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
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 20s;
constexpr char kArea[] = "0";
constexpr char kSpine[] = "bbf01-sp001.dfw1";
constexpr char kLeaf[] = "bbf01-ld001.dfw1";
constexpr char kObserver[] = "eb01.rva1";
constexpr char kEdgePeer[] = "eb02.rva1";
constexpr char kFabric[] = "bbf01.dfw1";
constexpr char kLeafKey[] = "adj:bbf01-ld001.dfw1";
constexpr char kFabricAdjKey[] = "adj:bbf01.dfw1";
constexpr char kVirtualPrefix[] = "2001:db8:bbf::/48";
constexpr char kVirtualKey[] = "prefix:bbf01.dfw1:[2001:db8:bbf::/48]";
constexpr char kControlPrefix[] = "2001:db8:10::/64";
constexpr char kRemovalMarker[] = "2001:db8:11::/64";
constexpr char kRestoreMarker[] = "2001:db8:12::/64";

void
configure(thrift::OpenrConfig& config) {
  thrift::FabricConfig fabric;
  fabric.fabric_name() = kFabric;
  fabric.fabric_prefixes() = {kVirtualPrefix};
  fabric.fabric_leaf_regexes() = {R"(^bbf01-ld\d{3}\.dfw1$)"};
  fabric.fabric_spine_regexes() = {R"(^bbf01-sp\d{3}\.dfw1$)"};
  fabric.fabric_interface_regexes() = {"^e2e-dut-1$"};
  config.fabric_config() = std::move(fabric);
  config.enable_rib_policy() = false;
}

KvClient
connect(folly::EventBase& evb, int32_t port) {
  if (port <= 0 || port > 65535) {
    throw std::invalid_argument("Expected a loopback KvStore port");
  }
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(
      &evb, "::1", static_cast<uint16_t>(port), kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

template <typename Predicate>
bool
awaitSnapshot(Predicate ready) {
  const auto deadline = Clock::now() + kTimeout;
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
      throw std::runtime_error("Could not schedule KvStore observation");
    }
    evb.loopForever();
  }
  return true;
}

bool
initialized(const thrift::PeersMap& peers, const char* name) {
  const auto it = peers.find(name);
  return it != peers.end() &&
      *it->second.state() == thrift::KvStorePeerState::INITIALIZED;
}

thrift::KeyVals
readKeys(KvClient& client, const std::vector<std::string>& keys) {
  thrift::Publication result;
  client.sync_getKvStoreKeyValsArea(result, keys, kArea);
  EXPECT_EQ(kArea, *result.area());
  return std::move(*result.keyVals());
}

void
publishAdjacency(
    KvClient& dut, int64_t version, const thrift::AdjacencyDatabase& db) {
  apache::thrift::CompactSerializer serializer;
  const auto& origin = *db.thisNodeName();
  thrift::KeySetParams params;
  params.keyVals()->emplace(
      "adj:" + origin,
      createThriftValue(version, origin, writeThriftObjStr(db, serializer)));
  params.senderId() = kLeaf;
  params.nodeIds() = {kLeaf};
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, params, kArea);
  ASSERT_TRUE(result.noMergeReasons()->empty());
}

using Edges = std::vector<thrift::Adjacency>;

void
expectProjection(
    KvClient& observer, const Edges& expected, int64_t& lastVersion) {
  thrift::Value value;
  ASSERT_TRUE(awaitSnapshot([&] {
    const auto keys = readKeys(observer, {kFabricAdjKey});
    const auto it = keys.find(kFabricAdjKey);
    if (it == keys.end() || !it->second.value() ||
        *it->second.version() <= lastVersion) {
      return false;
    }
    value = it->second;
    return true;
  })) << "EB did not receive a newer fabric adjacency";
  lastVersion = *value.version();
  EXPECT_EQ(kSpine, *value.originatorId());
  apache::thrift::CompactSerializer serializer;
  const auto db =
      readThriftObjStr<thrift::AdjacencyDatabase>(*value.value(), serializer);
  EXPECT_EQ(kArea, *db.area());
  EXPECT_EQ(kFabric, *db.thisNodeName());
  EXPECT_EQ(expected, *db.adjacencies());
}

void
expectRetainedPrefix(KvClient& observer, const thrift::Value& baseline) {
  const auto keys = readKeys(observer, {kVirtualKey});
  ASSERT_TRUE(keys.contains(kVirtualKey));
  const auto& value = keys.at(kVirtualKey);
  EXPECT_EQ(kSpine, *value.originatorId());
  EXPECT_EQ(*baseline.version(), *value.version());
  EXPECT_EQ(baseline.value().to_optional(), value.value().to_optional());
}

void
expectLiveFib(OpenrE2eLab& lab, const char* marker) {
  lab.advertisePrefix(kLeaf, marker);
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(call) << marker;
    if (call->method == "deleteUnicastRoutes") {
      EXPECT_EQ(
          call->prefixes.end(),
          std::ranges::find(call->prefixes, kControlPrefix));
    }
    if (call->accepted && call->method == "addUnicastRoutes" &&
        std::ranges::find(call->acceptedPrefixes, marker) !=
            call->acceptedPrefixes.end()) {
      EXPECT_TRUE(lab.awaitProgrammedRoute(marker, {kLeaf}, 0ms));
      EXPECT_TRUE(lab.awaitProgrammedRoute(kControlPrefix, {kLeaf}, 0ms));
      return;
    }
  }
  FAIL() << "FibService did not accept the live leaf marker " << marker;
}

TEST(
    FabricProjectionEdgesE2ETest,
    LastLeafEdgeWithdrawsAndReturnsWithSameGenerator) {
  int32_t port{0};
  OpenrE2eLab lab{kSpine, [&](thrift::OpenrConfig& config) {
                    configure(config);
                    port = *config.thrift_server()->kvstore_peer_port();
                  }};
  // The observer uses a lab-only peering to the spine. Only leaf edges are
  // projected.
  lab.addPeer(kLeaf);
  lab.addPeer(kObserver);
  lab.start();

  folly::EventBase evb;
  auto dut = connect(evb, port);
  thrift::PeersMap peers;
  ASSERT_TRUE(awaitSnapshot([&] {
    dut.sync_getKvStorePeersArea(peers, kArea);
    return initialized(peers, kLeaf) && initialized(peers, kObserver);
  }));
  const auto& peer = peers.at(kObserver);
  ASSERT_EQ("::1", *peer.peerAddr());
  auto eb = connect(evb, *peer.ctrlPort());

  lab.advertisePrefix(kLeaf, kControlPrefix);
  ASSERT_TRUE(awaitSnapshot([&] {
    return lab.awaitProgrammedRoute(kControlPrefix, {kLeaf}, 0ms);
  })) << "The reciprocal internal spine-leaf path must program the control route";
  lab.startFibServiceObservation();

  const auto source = readKeys(dut, {kLeafKey});
  ASSERT_TRUE(source.contains(kLeafKey));
  const auto& leafValue = source.at(kLeafKey);
  ASSERT_TRUE(leafValue.value());
  apache::thrift::CompactSerializer serializer;
  const auto internal = readThriftObjStr<thrift::AdjacencyDatabase>(
      *leafValue.value(), serializer);
  ASSERT_EQ(kLeaf, *internal.thisNodeName());
  ASSERT_EQ(1, internal.adjacencies()->size());
  ASSERT_EQ(kSpine, *internal.adjacencies()->front().otherNodeName());
  const auto edge = createAdjacency(
      kEdgePeer, "Po10002", "Po10020", "fe80::42", "0.0.0.0", 10, 0);
  auto withEdge = internal;
  withEdge.adjacencies()->push_back(edge);
  const auto reverse = createAdjacency(
      kFabric, "Po10020", "Po10002", "fe80::41", "0.0.0.0", 10, 0);
  const auto reverseDb = createAdjDb(kEdgePeer, {reverse}, 0, false, kArea);
  ASSERT_NO_FATAL_FAILURE(publishAdjacency(dut, /*version=*/1, reverseDb));

  auto leafVersion = *leafValue.version();
  int64_t fabricVersion{0};
  ASSERT_NO_FATAL_FAILURE(publishAdjacency(dut, ++leafVersion, withEdge));
  ASSERT_NO_FATAL_FAILURE(expectProjection(eb, {edge}, fabricVersion));
  thrift::KeyVals keys;
  ASSERT_TRUE(awaitSnapshot([&] {
    keys = readKeys(eb, {kVirtualKey});
    return keys.contains(kVirtualKey);
  }));
  const auto virtualValue = keys.at(kVirtualKey);
  ASSERT_TRUE(virtualValue.value());
  EXPECT_EQ(kSpine, *virtualValue.originatorId());
  const auto prefixDb = readThriftObjStr<thrift::PrefixDatabase>(
      *virtualValue.value(), serializer);
  EXPECT_EQ(kFabric, *prefixDb.thisNodeName());
  EXPECT_FALSE(*prefixDb.deletePrefix());
  ASSERT_EQ(1, prefixDb.prefixEntries()->size());
  EXPECT_EQ(
      folly::IPAddress::createNetwork(kVirtualPrefix),
      toIPNetwork(*prefixDb.prefixEntries()->front().prefix()));

  ASSERT_NO_FATAL_FAILURE(publishAdjacency(dut, ++leafVersion, internal));
  ASSERT_NO_FATAL_FAILURE(expectProjection(eb, {}, fabricVersion));
  ASSERT_NO_FATAL_FAILURE(expectLiveFib(lab, kRemovalMarker));
  ASSERT_NO_FATAL_FAILURE(expectRetainedPrefix(eb, virtualValue));

  ASSERT_NO_FATAL_FAILURE(publishAdjacency(dut, ++leafVersion, withEdge));
  ASSERT_NO_FATAL_FAILURE(expectProjection(eb, {edge}, fabricVersion));
  ASSERT_NO_FATAL_FAILURE(expectLiveFib(lab, kRestoreMarker));
  ASSERT_NO_FATAL_FAILURE(expectRetainedPrefix(eb, virtualValue));
}

} // namespace
} // namespace openr::e2e
