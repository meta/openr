/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr char kDut[] = "startup-dut";
constexpr char kHealthy[] = "healthy";
constexpr char kOther[] = "other-peer";
constexpr char kArea[] = "fabric";
constexpr char kDefaultArea[] = "0";
constexpr char kHealthyDutIf[] = "dut-healthy";
constexpr char kOtherDutIf[] = "dut-other";
constexpr char kOtherPeerIf[] = "peer-other";
constexpr char kOtherDutV6[] = "fe80::31";
constexpr char kOtherPeerV6[] = "fe80::32";
constexpr char kOtherDutV4[] = "192.0.2.10";
constexpr char kOtherPeerV4[] = "192.0.2.11";
constexpr char kHealthyPrefix[] = "2001:db8:31::/64";
constexpr char kOtherPrefix[] = "2001:db8:32::/64";
constexpr std::int32_t kOtherNodeLabel{4032};
constexpr std::int32_t kOtherAdjLabel{6032};
constexpr std::int32_t kRpcTimeoutMs{5000};
constexpr std::chrono::seconds kConvergenceTimeout{20};
constexpr std::chrono::seconds kFastFallThrough{2};
constexpr std::chrono::seconds kDeferredFallThrough{120};
// This window covers the lab's four-second maximum Spark discovery interval.
constexpr std::chrono::seconds kGatedObservation{6};

enum class InitialAdjacency { RECIPROCAL, MISSING_REVERSE };

folly::CIDRNetwork
hostAddress(const char* address, const char* mask) {
  return folly::IPAddress::createNetwork(
      std::string{address} + mask, -1, /*mask=*/false);
}

Topology
startupTopology(
    InitialAdjacency initialAdjacency,
    std::chrono::milliseconds fallThrough,
    std::int32_t& kvStorePort) {
  NodeOptions dut;
  dut.areas = {kArea, kDefaultArea};
  dut.customizeConfig = [fallThrough,
                         &kvStorePort](thrift::OpenrConfig& config) {
    kvStorePort = config.thrift_server()->kvstore_peer_port().value();
    config.decision_config()->unblock_initial_routes_ms() = fallThrough.count();
    thrift::AreaConfig area;
    area.area_id() = kArea;
    area.include_interface_regexes() = {kHealthyDutIf, kOtherDutIf};
    area.neighbor_regexes() = {kHealthy, kOther};
    config.areas() = {std::move(area)};
  };

  NodeOptions healthy;
  healthy.areas = {kArea};
  LinkOptions healthyLink;
  healthyLink.area = kArea;
  healthyLink.first.interfaceName = kHealthyDutIf;

  NodeOptions other;
  other.areas = {kArea};
  other.nodeLabel = kOtherNodeLabel;
  LinkOptions otherLink;
  otherLink.area = kArea;
  if (initialAdjacency == InitialAdjacency::MISSING_REVERSE) {
    /*
     * Spark accepts the peer's area-0 handshake in the named DUT area. The
     * peer's named-area adjacency DB is empty because its link belongs to 0.
     * The healthy peer relays that DB and both named-area prefixes at sync.
     */
    other.areas.push_back(kDefaultArea);
    otherLink.area = kDefaultArea;
  }
  otherLink.first.interfaceName = kOtherDutIf;
  otherLink.first.addresses = {
      hostAddress(kOtherDutV6, "/64"), hostAddress(kOtherDutV4, "/31")};
  otherLink.second.interfaceName = kOtherPeerIf;
  otherLink.second.addresses = {
      hostAddress(kOtherPeerV6, "/64"), hostAddress(kOtherPeerV4, "/31")};
  otherLink.second.adjacencyLabel = kOtherAdjLabel;

  PrefixOptions prefix;
  prefix.area = kArea;
  return TopologyBuilder{"startup-initial-route-build"}
      .realNode(kDut, dut)
      .syntheticNode(kHealthy, healthy)
      .syntheticNode(kOther, other)
      .link(kDut, kHealthy, healthyLink)
      .link(kDut, kOther, otherLink)
      .prefix(kHealthy, kHealthyPrefix, prefix)
      .prefix(kOther, kOtherPrefix, prefix)
      .build();
}

std::string
adjKey(const char* node) {
  return std::string{"adj:"} + node;
}

std::string
prefixKey(const char* node, const char* cidr) {
  return PrefixKey(node, folly::IPAddress::createNetwork(cidr), kArea)
      .getPrefixKeyV2();
}

class KvStoreWire {
 public:
  explicit KvStoreWire(std::int32_t port)
      : client_(connect(eventBase_, port)) {}

  thrift::KeyVals
  read(const std::vector<std::string>& keys) {
    thrift::Publication result;
    client_.sync_getKvStoreKeyValsArea(result, keys, kArea);
    return std::move(*result.keyVals());
  }

  void
  publishReverseAdjacency(std::int64_t version) {
    const auto reverse = createAdjacency(
        kDut,
        kOtherPeerIf,
        kOtherDutIf,
        kOtherDutV6,
        kOtherDutV4,
        /*metric=*/1,
        kOtherAdjLabel);
    const auto database = createAdjDb(
        kOther, {reverse}, kOtherNodeLabel, /*overLoadBit=*/false, kArea);
    apache::thrift::CompactSerializer serializer;
    thrift::KeySetParams params;
    params.keyVals()->emplace(
        adjKey(kOther),
        createThriftValue(
            version, kOther, writeThriftObjStr(database, serializer)));
    params.senderId() = kOther;
    params.nodeIds() = {kOther};
    client_.sync_setKvStoreKeyVals(params, kArea);
  }

 private:
  static apache::thrift::RocketClientChannel::Ptr
  connect(folly::EventBase& eventBase, std::int32_t port) {
    auto socket = folly::AsyncSocket::newSocket(
        &eventBase, "::1", static_cast<std::uint16_t>(port), kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    return channel;
  }

  folly::EventBase eventBase_;
  apache::thrift::Client<thrift::KvStoreService> client_;
};

bool
hasAdjacency(
    const thrift::AdjacencyDatabase& database,
    const char* peer,
    const char* localIf) {
  return std::any_of(
      database.adjacencies()->begin(),
      database.adjacencies()->end(),
      [peer, localIf](const thrift::Adjacency& adjacency) {
        return *adjacency.otherNodeName() == peer &&
            *adjacency.ifName() == localIf;
      });
}

void
expectInitialPublications(
    KvStoreWire& wire,
    InitialAdjacency initialAdjacency,
    std::int64_t& otherVersion) {
  const auto dutKey = adjKey(kDut);
  const auto healthyKey = adjKey(kHealthy);
  const auto otherKey = adjKey(kOther);
  const auto healthyPrefixKey = prefixKey(kHealthy, kHealthyPrefix);
  const auto otherPrefixKey = prefixKey(kOther, kOtherPrefix);
  const auto keys = wire.read(
      {dutKey, healthyKey, otherKey, healthyPrefixKey, otherPrefixKey});
  for (const auto& key :
       {dutKey, healthyKey, otherKey, healthyPrefixKey, otherPrefixKey}) {
    ASSERT_TRUE(keys.contains(key)) << "Missing named-area key " << key;
    ASSERT_TRUE(keys.at(key).value().has_value()) << key;
  }

  apache::thrift::CompactSerializer serializer;
  const auto dut = readThriftObjStr<thrift::AdjacencyDatabase>(
      *keys.at(dutKey).value(), serializer);
  const auto healthy = readThriftObjStr<thrift::AdjacencyDatabase>(
      *keys.at(healthyKey).value(), serializer);
  const auto other = readThriftObjStr<thrift::AdjacencyDatabase>(
      *keys.at(otherKey).value(), serializer);
  ASSERT_TRUE(hasAdjacency(dut, kHealthy, kHealthyDutIf));
  ASSERT_TRUE(hasAdjacency(dut, kOther, kOtherDutIf));
  ASSERT_EQ(1, healthy.adjacencies()->size());
  ASSERT_EQ(kDut, *healthy.adjacencies()->front().otherNodeName());
  if (initialAdjacency == InitialAdjacency::MISSING_REVERSE) {
    ASSERT_TRUE(other.adjacencies()->empty());
  } else {
    ASSERT_TRUE(hasAdjacency(other, kDut, kOtherPeerIf));
  }
  otherVersion = *keys.at(otherKey).version();
}

void
expectSparkPeers(OpenrE2eLab& lab) {
  for (const auto* peer : {kHealthy, kOther}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kConvergenceTimeout))
        << peer;
  }
}

void
expectBothRoutes(OpenrE2eLab& lab) {
  ASSERT_TRUE(
      lab.awaitProgrammedRoute(kOtherPrefix, {kOther}, kConvergenceTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(
      kHealthyPrefix, {kHealthy}, kConvergenceTimeout));
}

// Regression for https://www.internalfb.com/sevmanager/view/430957
TEST(StartupE2ETest, PartialAdjacencyDoesNotBlockHealthyRoutePastFallThrough) {
  constexpr auto kInitial = InitialAdjacency::MISSING_REVERSE;
  std::int32_t port{0};
  OpenrE2eLab lab{startupTopology(kInitial, kFastFallThrough, port)};
  lab.start();
  ASSERT_GT(port, 0);
  ASSERT_NO_FATAL_FAILURE(expectSparkPeers(lab));

  ASSERT_TRUE(lab.awaitProgrammedRoute(
      kHealthyPrefix, {kHealthy}, kConvergenceTimeout));
  KvStoreWire wire{port};
  std::int64_t otherVersion{0};
  ASSERT_NO_FATAL_FAILURE(
      expectInitialPublications(wire, kInitial, otherVersion));
  ASSERT_TRUE(lab.awaitRouteAbsent(kOtherPrefix, std::chrono::milliseconds{0}));

  wire.publishReverseAdjacency(otherVersion + 1);
  expectBothRoutes(lab);
}

TEST(StartupE2ETest, ReciprocalUpdateUnblocksStartupBeforeFallThrough) {
  constexpr auto kInitial = InitialAdjacency::MISSING_REVERSE;
  std::int32_t port{0};
  OpenrE2eLab lab{startupTopology(kInitial, kDeferredFallThrough, port)};
  lab.start();
  ASSERT_GT(port, 0);
  ASSERT_NO_FATAL_FAILURE(expectSparkPeers(lab));

  ASSERT_FALSE(lab.awaitComputedRoute(kHealthyPrefix, kGatedObservation));
  KvStoreWire wire{port};
  std::int64_t otherVersion{0};
  ASSERT_NO_FATAL_FAILURE(
      expectInitialPublications(wire, kInitial, otherVersion));
  ASSERT_TRUE(
      lab.awaitRouteAbsent(kHealthyPrefix, std::chrono::milliseconds{0}));
  ASSERT_TRUE(lab.awaitRouteAbsent(kOtherPrefix, std::chrono::milliseconds{0}));

  wire.publishReverseAdjacency(otherVersion + 1);
  expectBothRoutes(lab);
}

TEST(StartupE2ETest, ReciprocalPeersProgramBothRoutesWithoutRepair) {
  constexpr auto kInitial = InitialAdjacency::RECIPROCAL;
  std::int32_t port{0};
  OpenrE2eLab lab{startupTopology(kInitial, kDeferredFallThrough, port)};
  lab.start();
  ASSERT_GT(port, 0);
  ASSERT_NO_FATAL_FAILURE(expectSparkPeers(lab));

  ASSERT_NO_FATAL_FAILURE(expectBothRoutes(lab));
  KvStoreWire wire{port};
  std::int64_t otherVersion{0};
  ASSERT_NO_FATAL_FAILURE(
      expectInitialPublications(wire, kInitial, otherVersion));
}

TEST(StartupE2ETest, InitializationModeControlsSelfAdjacencyBarrier) {
  constexpr char kDiscard[] = "2001:db8:33::/48";
  for (const bool optimize : {false, true}) {
    SCOPED_TRACE(optimize);
    std::int32_t port{0};
    const auto configure = [&](thrift::OpenrConfig& config) {
      port = config.thrift_server()->kvstore_peer_port().value();
      config.enable_init_optimization() = optimize;
      config.adj_hold_time_s() = 40;
      thrift::AreaConfig area;
      area.area_id() = kArea;
      area.include_interface_regexes() = {".*"};
      area.neighbor_regexes() = {".*"};
      config.areas() = {std::move(area)};
      thrift::OriginatedPrefix discard;
      discard.prefix() = kDiscard;
      discard.install_to_fib() = true;
      discard.minimum_supporting_routes() = 0;
      config.originated_prefixes() = std::vector{std::move(discard)};
    };
    OpenrE2eLab lab{kDut, configure};
    lab.startFibServiceObservation();
    lab.start();
    const auto sync = lab.awaitFibServiceCall(std::chrono::seconds{30});
    ASSERT_TRUE(sync);
    ASSERT_EQ("syncFib", sync->method);
    ASSERT_TRUE(sync->accepted);
    if (optimize) {
      EXPECT_EQ(std::vector<std::string>{kDiscard}, sync->prefixes);
      ASSERT_EQ(1, sync->routes.size());
      EXPECT_TRUE(sync->routes.front().nextHops()->empty());
      EXPECT_TRUE(
          lab.awaitProgrammedRoute(kDiscard, {}, std::chrono::milliseconds{0}));
    } else {
      EXPECT_TRUE(sync->prefixes.empty());
      EXPECT_TRUE(lab.awaitRouteAbsent(kDiscard, std::chrono::milliseconds{0}));
    }

    ASSERT_GT(port, 0);
    KvStoreWire wire{port};
    const auto adj = adjKey(kDut);
    const auto adjacency = wire.read({adj});
    ASSERT_EQ(optimize, adjacency.contains(adj));
    if (optimize) {
      ASSERT_TRUE(adjacency.at(adj).value());
      apache::thrift::CompactSerializer serializer;
      const auto db = readThriftObjStr<thrift::AdjacencyDatabase>(
          *adjacency.at(adj).value(), serializer);
      EXPECT_EQ(kDut, *db.thisNodeName());
      EXPECT_EQ(kArea, *db.area());
      EXPECT_TRUE(db.adjacencies()->empty());
    }
  }
}

} // namespace
} // namespace openr::e2e
