/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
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
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using AdjDb = thrift::AdjacencyDatabase;
using AreaDbs = std::map<std::string, std::vector<AdjDb>>;

constexpr auto kTimeout = 25s;
constexpr char kArea[] = "0";
constexpr char kDut[] = "fabric-spine";
constexpr char kAnchor[] = "leaf-anchor";
constexpr char kCandidate[] = "leaf-candidate";
constexpr char kExternal[] = "external-eb";
constexpr char kAlias[] = "test-fabric";
constexpr char kAnchorIf[] = "inside-anchor";
constexpr char kCandidateIf[] = "inside-candidate";
constexpr char kAnchorHop[] = "fe80::12";
constexpr char kCandidateHop[] = "fe80::22";
constexpr char kLeafEdge[] = "candidate-out";
constexpr char kExternalEdge[] = "out-candidate";
constexpr char kOutside[] = "2001:db8:201::/64";
constexpr char kVirtual[] = "2001:db8:202::/64";
constexpr char kControl[] = "2001:db8:203::/64";
constexpr char kBeforeLeaf[] = "2001:db8:204::/64";
constexpr char kAfterLeaf[] = "2001:db8:205::/64";
constexpr char kAfterRemoval[] = "2001:db8:206::/64";

LinkOptions
inside(const char* interface, const char* peerAddress) {
  LinkOptions link;
  link.first.interfaceName = interface;
  link.second.addresses = {
      folly::IPAddress::createNetwork(peerAddress, 64, /*mask=*/false)};
  return link;
}

Topology
makeTopology(std::uint16_t& kvPort) {
  NodeOptions router;
  router.customizeConfig = [&kvPort](thrift::OpenrConfig& config) {
    kvPort = static_cast<std::uint16_t>(
        *config.thrift_server()->kvstore_peer_port());
    thrift::FabricConfig fabric;
    fabric.fabric_name() = kAlias;
    fabric.fabric_prefixes() = {kVirtual};
    fabric.fabric_interface_regexes() = {"^inside-.*$"};
    fabric.fabric_spine_regexes() = {"^fabric-spine$"};
    fabric.fabric_leaf_regexes() = {"^leaf-(anchor|candidate)$"};
    config.fabric_config() = std::move(fabric);
    config.enable_rib_policy() = false;
  };
  LinkOptions existing;
  existing.metric = 30;
  return TopologyBuilder{"fabric-alias-arrival-order"}
      .realNode(kDut, router)
      .syntheticNode(kAnchor)
      .syntheticNode(kCandidate)
      .syntheticNode(kExternal)
      .link(kDut, kAnchor, inside(kAnchorIf, kAnchorHop))
      .link(kDut, kCandidate, inside(kCandidateIf, kCandidateHop))
      .link(kAnchor, kExternal, existing)
      .prefix(kExternal, kOutside)
      .prefix(kAnchor, kControl)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  constexpr int kRpcMs = 5000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcMs);
  return channel;
}

std::string
adjKey(const char* node) {
  return std::string{"adj:"} + node;
}

struct VersionedAdjacency {
  std::int64_t version;
  AdjDb database;
};

class Wire {
 public:
  Wire(std::uint16_t kvPort, std::uint16_t controlPort)
      : kv_{connect(evb_, kvPort)}, control_{connect(evb_, controlPort)} {}

  std::optional<VersionedAdjacency>
  readAdj(const char* node) {
    const auto key = adjKey(node);
    thrift::Publication response;
    kv_.sync_getKvStoreKeyValsArea(response, {key}, kArea);
    const auto found = response.keyVals()->find(key);
    if (found == response.keyVals()->end() || !found->second.value()) {
      return std::nullopt;
    }
    return VersionedAdjacency{
        *found->second.version(),
        readThriftObjStr<AdjDb>(*found->second.value(), serializer_)};
  }

  void
  sendAdj(const char* node, const AdjDb& database, std::int64_t version) {
    send(
        {{adjKey(node),
          createThriftValue(
              version, node, writeThriftObjStr(database, serializer_))}});
  }

  void
  sendVirtualPrefix() {
    auto [key, database] = createPrefixKeyAndDb(
        kAlias, createPrefixEntry(toIpPrefix(kVirtual)), kArea);
    send(
        {{key.getPrefixKeyV2(),
          createThriftValue(
              1, kCandidate, writeThriftObjStr(database, serializer_))}});
  }

  AreaDbs
  decision(bool bidir) {
    thrift::AdjacenciesFilter filter;
    filter.selectAreas().ensure().insert(kArea);
    AreaDbs response;
    control_.sync_getDecisionAreaAdjacenciesComputed(response, filter, bidir);
    return response;
  }

 private:
  void
  send(thrift::KeyVals changes) {
    thrift::KeySetParams params;
    params.keyVals() = std::move(changes);
    params.nodeIds() = {kCandidate};
    params.senderId() = kCandidate;
    thrift::SetKeyValsResult result;
    kv_.sync_setKvStoreKeyValues(result, params, kArea);
    EXPECT_TRUE(result.noMergeReasons()->empty());
  }

  folly::EventBase evb_;
  apache::thrift::Client<thrift::KvStoreService> kv_;
  apache::thrift::Client<thrift::OpenrCtrl> control_;
  apache::thrift::CompactSerializer serializer_;
};

const AdjDb*
findDb(const AreaDbs& result, const char* node) {
  const auto area = result.find(kArea);
  if (area == result.end()) {
    return nullptr;
  }
  const auto& databases = area->second;
  const auto found = std::ranges::find_if(
      databases, [&](const auto& db) { return *db.thisNodeName() == node; });
  return found == databases.end() ? nullptr : &*found;
}

bool
hasPort(const AdjDb& db, const char* interface, const char* otherInterface) {
  return std::ranges::any_of(*db.adjacencies(), [&](const auto& adj) {
    return *adj.ifName() == interface && *adj.otherIfName() == otherInterface;
  });
}

void
expectLinkProjection(Wire& wire, bool paired) {
  const auto raw = wire.decision(/*bidir=*/false);
  const auto* rawAlias = findDb(raw, kAlias);
  const auto* rawExternal = findDb(raw, kExternal);
  ASSERT_NE(nullptr, rawAlias);
  ASSERT_NE(nullptr, rawExternal);
  EXPECT_TRUE(hasPort(*rawAlias, kLeafEdge, kExternalEdge));
  EXPECT_TRUE(hasPort(*rawExternal, kExternalEdge, kLeafEdge));

  const auto computed = wire.decision(/*bidir=*/true);
  const auto* alias = findDb(computed, kAlias);
  EXPECT_TRUE(alias == nullptr || alias->adjacencies()->empty());
  const auto* candidate = findDb(computed, kCandidate);
  ASSERT_NE(nullptr, candidate);
  EXPECT_EQ(paired, hasPort(*candidate, kLeafEdge, kExternalEdge));
}

void
expectMarkerWithoutVirtualRoute(OpenrE2eLab& lab, const char* marker) {
  lab.advertisePrefix(kAnchor, marker);
  const auto deadline = Clock::now() + kTimeout;
  while (Clock::now() < deadline) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()));
    ASSERT_TRUE(call) << marker;
    EXPECT_EQ(
        call->prefixes.end(), std::ranges::find(call->prefixes, kVirtual));
    if (std::ranges::find(call->acceptedPrefixes, marker) !=
        call->acceptedPrefixes.end()) {
      ASSERT_TRUE(lab.awaitProgrammedRoute(marker, {kAnchor}, kTimeout));
      EXPECT_TRUE(lab.awaitRouteAbsent(kVirtual, 0ms));
      EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kAnchor}, 0ms));
      return;
    }
  }
  FAIL() << "Missing FibService marker: " << marker;
}

// D131471776: an external reverse record must resolve to a real leaf.
TEST(FabricAliasOrderE2ETest, LateLeafRecordPairsOnlyThePhysicalLink) {
  std::uint16_t kvPort{0};
  OpenrE2eLab lab{makeTopology(kvPort)};
  lab.start();
  ASSERT_NE(0, kvPort);
  ASSERT_TRUE(lab.awaitAdjacency(kCandidate, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kOutside, {kAnchor}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kAnchor}, kTimeout));
  Wire wire{kvPort, lab.controlPort()};
  const auto external = wire.readAdj(kExternal);
  const auto leaf = wire.readAdj(kCandidate);
  ASSERT_TRUE(external);
  ASSERT_TRUE(leaf);
  ASSERT_FALSE(wire.readAdj(kAlias));

  const auto forward = createAdjacency(
      kExternal, kLeafEdge, kExternalEdge, "fe80::41", "0.0.0.0", 1, 0);
  auto lateReverse = external->database;
  lateReverse.adjacencies()->push_back(createAdjacency(
      kAlias, kExternalEdge, kLeafEdge, "fe80::42", "0.0.0.0", 1, 0));
  lab.startFibServiceObservation();
  wire.sendAdj(
      kAlias,
      createAdjDb(kAlias, {forward}, 0, /*overLoadBit=*/false, kArea),
      1);
  wire.sendVirtualPrefix();
  wire.sendAdj(kExternal, lateReverse, external->version + 1);
  ASSERT_NO_FATAL_FAILURE(expectMarkerWithoutVirtualRoute(lab, kBeforeLeaf));
  ASSERT_NO_FATAL_FAILURE(expectLinkProjection(wire, /*paired=*/false));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kOutside, {kAnchor}, 0ms));

  auto repaired = leaf->database;
  repaired.adjacencies()->push_back(forward);
  wire.sendAdj(kCandidate, repaired, leaf->version + 1);
  ASSERT_NO_FATAL_FAILURE(expectMarkerWithoutVirtualRoute(lab, kAfterLeaf));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kOutside, {kCandidate}, kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectLinkProjection(wire, /*paired=*/true));

  wire.sendAdj(kCandidate, leaf->database, leaf->version + 2);
  ASSERT_NO_FATAL_FAILURE(expectMarkerWithoutVirtualRoute(lab, kAfterRemoval));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kOutside, {kAnchor}, kTimeout));
  EXPECT_NO_FATAL_FAILURE(expectLinkProjection(wire, /*paired=*/false));
}

} // namespace
} // namespace openr::e2e
