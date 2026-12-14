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

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr auto kTimeout = std::chrono::seconds{20};
constexpr auto kSnapshot = std::chrono::milliseconds::zero();
constexpr std::int32_t kRpcTimeoutMs{5000};
constexpr char kArea[] = "0";
constexpr char kDut[] = "dut";
constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kRemote[] = "remote";
constexpr char kAlphaFast[] = "alpha-fast";
constexpr char kAlphaSlow[] = "alpha-slow";
constexpr char kRemoteFast[] = "remote-fast";
constexpr char kRemoteSlow[] = "remote-slow";
constexpr char kTarget[] = "2001:db8:41::/64";
constexpr char kControl[] = "2001:db8:42::/64";

LinkOptions
remoteLink(const char* localIf, const char* remoteIf, std::int32_t metric) {
  LinkOptions link;
  link.first.interfaceName = localIf;
  link.second.interfaceName = remoteIf;
  link.metric = metric;
  return link;
}

Topology
makeTopology(std::uint16_t& kvStorePort) {
  NodeOptions dut;
  dut.customizeConfig = [&kvStorePort](thrift::OpenrConfig& config) {
    kvStorePort = config.thrift_server()->kvstore_peer_port().value();
  };
  // If alpha's fast link is unusable, beta beats alpha's slow link.
  return TopologyBuilder{"remote-adjacency-projection"}
      .realNode(kDut, dut)
      .syntheticNode(kAlpha)
      .syntheticNode(kBeta)
      .syntheticNode(kRemote)
      .link(kDut, kAlpha)
      .link(kDut, kBeta)
      .link(kAlpha, kRemote, remoteLink(kAlphaFast, kRemoteFast, 1))
      .link(kAlpha, kRemote, remoteLink(kAlphaSlow, kRemoteSlow, 20))
      .link(kBeta, kRemote, remoteLink("beta-backup", "remote-backup", 10))
      .prefix(kRemote, kTarget)
      .prefix(kBeta, kControl)
      .build();
}

using AdjacencyDb = thrift::AdjacencyDatabase;
using AreaAdjacencies = std::map<std::string, std::vector<AdjacencyDb>>;

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& eventBase, std::uint16_t port) {
  auto socket =
      folly::AsyncSocket::newSocket(&eventBase, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

std::string
adjacencyKey(const std::string& node) {
  return "adj:" + node;
}

struct VersionedAdjacency {
  std::int64_t version;
  AdjacencyDb database;
};

class KvStoreWire {
 public:
  explicit KvStoreWire(std::uint16_t port)
      : client_(connect(eventBase_, port)) {}

  std::optional<VersionedAdjacency>
  read(const std::string& node) {
    const auto key = adjacencyKey(node);
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(publication, {key}, kArea);
    const auto it = publication.keyVals()->find(key);
    if (it == publication.keyVals()->end() || !it->second.value()) {
      return std::nullopt;
    }
    return VersionedAdjacency{
        *it->second.version(),
        readThriftObjStr<AdjacencyDb>(*it->second.value(), serializer_)};
  }

  void
  publish(const AdjacencyDb& database, std::int64_t version) {
    const auto& node = *database.thisNodeName();
    thrift::KeySetParams params;
    params.keyVals()->emplace(
        adjacencyKey(node),
        createThriftValue(
            version, node, writeThriftObjStr(database, serializer_)));
    params.senderId() = node;
    params.nodeIds() = {node};
    client_.sync_setKvStoreKeyVals(params, kArea);
  }

 private:
  folly::EventBase eventBase_;
  apache::thrift::Client<thrift::KvStoreService> client_;
  apache::thrift::CompactSerializer serializer_;
};

class DecisionWire {
 public:
  explicit DecisionWire(std::uint16_t port)
      : client_(connect(eventBase_, port)) {}

  AreaAdjacencies
  read(bool bidir) {
    thrift::AdjacenciesFilter filter;
    filter.selectAreas().ensure().insert(kArea);
    AreaAdjacencies result;
    client_.sync_getDecisionAreaAdjacenciesComputed(result, filter, bidir);
    return result;
  }

 private:
  folly::EventBase eventBase_;
  apache::thrift::Client<thrift::OpenrCtrl> client_;
};

const AdjacencyDb*
findDatabase(const AreaAdjacencies& areas, const std::string& node) {
  const auto area = areas.find(kArea);
  if (area == areas.end()) {
    return nullptr;
  }
  const auto& databases = area->second;
  const auto it =
      std::find_if(databases.begin(), databases.end(), [&](const auto& db) {
        return *db.thisNodeName() == node;
      });
  return it == databases.end() ? nullptr : &*it;
}

std::vector<thrift::Adjacency>
linksTo(const AdjacencyDb& database, const std::string& peer) {
  std::vector<thrift::Adjacency> links;
  for (const auto& adjacency : *database.adjacencies()) {
    if (*adjacency.otherNodeName() == peer) {
      links.push_back(adjacency);
    }
  }
  return links;
}

void
expectInterfacePair(
    const AdjacencyDb& database,
    const char* localIf,
    const char* peer,
    const char* peerIf,
    std::int32_t metric) {
  const auto& adjacencies = *database.adjacencies();
  const auto it = std::find_if(
      adjacencies.begin(), adjacencies.end(), [&](const auto& adjacency) {
        return *adjacency.ifName() == localIf;
      });
  ASSERT_NE(adjacencies.end(), it) << localIf;
  EXPECT_EQ(peer, *it->otherNodeName());
  EXPECT_EQ(peerIf, *it->otherIfName());
  EXPECT_EQ(metric, *it->metric());
  EXPECT_FALSE(*it->isOverloaded());
}

void
expectStored(
    KvStoreWire& wire, const AdjacencyDb& expected, std::int64_t version) {
  const auto stored = wire.read(*expected.thisNodeName());
  ASSERT_TRUE(stored) << *expected.thisNodeName();
  ASSERT_EQ(version, stored->version);
  EXPECT_EQ(expected, stored->database);
}

enum class PairState { CROSSED, RECIPROCAL, FAST_OVERLOADED };

void
expectProjection(
    DecisionWire& wire,
    const AdjacencyDb& alphaSource,
    const AdjacencyDb& remoteSource,
    PairState state) {
  const auto raw = wire.read(/*bidir=*/false);
  const auto* rawAlpha = findDatabase(raw, kAlpha);
  const auto* rawRemote = findDatabase(raw, kRemote);
  ASSERT_NE(nullptr, rawAlpha);
  ASSERT_NE(nullptr, rawRemote);
  EXPECT_EQ(alphaSource, *rawAlpha);
  EXPECT_EQ(remoteSource, *rawRemote);

  const auto computed = wire.read(/*bidir=*/true);
  const auto* alpha = findDatabase(computed, kAlpha);
  const auto* remote = findDatabase(computed, kRemote);
  ASSERT_NE(nullptr, alpha);
  ASSERT_NE(nullptr, remote);

  if (state == PairState::CROSSED) {
    EXPECT_TRUE(linksTo(*alpha, kRemote).empty());
    EXPECT_TRUE(linksTo(*remote, kAlpha).empty());
  } else {
    auto expectedAlpha = linksTo(alphaSource, kRemote);
    auto expectedRemote = linksTo(remoteSource, kAlpha);
    ASSERT_EQ(2, expectedAlpha.size());
    ASSERT_EQ(2, expectedRemote.size());
    if (state == PairState::FAST_OVERLOADED) {
      // Only alpha advertised overload. The projection sets it at both ends.
      for (auto& adjacency : expectedRemote) {
        EXPECT_FALSE(*adjacency.isOverloaded());
        adjacency.isOverloaded() = *adjacency.ifName() == kRemoteFast;
      }
    }
    EXPECT_THAT(
        linksTo(*alpha, kRemote),
        testing::UnorderedElementsAreArray(expectedAlpha));
    EXPECT_THAT(
        linksTo(*remote, kAlpha),
        testing::UnorderedElementsAreArray(expectedRemote));
  }

  // The Spark attachment and the backup link remain bidirectional.
  EXPECT_THAT(linksTo(*alpha, kDut), testing::SizeIs(1));
  EXPECT_THAT(linksTo(*remote, kBeta), testing::SizeIs(1));
}

void
expectForwarding(OpenrE2eLab& lab, const char* targetPeer) {
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {targetPeer}, kTimeout))
      << targetPeer;
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab.awaitAdjacency(kAlpha, /*isUp=*/true, kTimeout));
  EXPECT_TRUE(lab.awaitAdjacency(kBeta, /*isUp=*/true, kTimeout));
}

TEST(AdjacencyProjectionE2ETest, ProjectsExactRemotePairsAndPeerOverload) {
  std::uint16_t kvStorePort{0};
  OpenrE2eLab lab{makeTopology(kvStorePort)};
  lab.start();
  ASSERT_NE(0, kvStorePort);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kBeta}, kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectForwarding(lab, kAlpha));
  KvStoreWire kvStore{kvStorePort};
  DecisionWire decision{lab.controlPort()};

  const auto alpha = kvStore.read(kAlpha);
  const auto remote = kvStore.read(kRemote);
  ASSERT_TRUE(alpha);
  ASSERT_TRUE(remote);
  ASSERT_NO_FATAL_FAILURE(expectInterfacePair(
      alpha->database, kAlphaFast, kRemote, kRemoteFast, 1));
  ASSERT_NO_FATAL_FAILURE(expectInterfacePair(
      alpha->database, kAlphaSlow, kRemote, kRemoteSlow, 20));
  ASSERT_NO_FATAL_FAILURE(expectInterfacePair(
      remote->database, kRemoteFast, kAlpha, kAlphaFast, 1));
  ASSERT_NO_FATAL_FAILURE(expectInterfacePair(
      remote->database, kRemoteSlow, kAlpha, kAlphaSlow, 20));
  ASSERT_NO_FATAL_FAILURE(expectProjection(
      decision, alpha->database, remote->database, PairState::RECIPROCAL));

  // The crossed record names real interfaces on the right nodes. Neither
  // advertised alpha link has an exact reverse pair after this update.
  auto crossed = remote->database;
  auto& reverse = *crossed.adjacencies();
  std::erase_if(reverse, [](const auto& adjacency) {
    return *adjacency.ifName() == kRemoteSlow;
  });
  for (auto& adjacency : reverse) {
    if (*adjacency.ifName() == kRemoteFast) {
      adjacency.otherIfName() = kAlphaSlow;
    }
  }
  kvStore.publish(crossed, remote->version + 1);
  ASSERT_NO_FATAL_FAILURE(expectStored(kvStore, crossed, remote->version + 1));
  ASSERT_NO_FATAL_FAILURE(expectForwarding(lab, kBeta));
  ASSERT_NO_FATAL_FAILURE(
      expectProjection(decision, alpha->database, crossed, PairState::CROSSED));

  kvStore.publish(remote->database, remote->version + 2);
  ASSERT_NO_FATAL_FAILURE(
      expectStored(kvStore, remote->database, remote->version + 2));
  ASSERT_NO_FATAL_FAILURE(expectForwarding(lab, kAlpha));
  ASSERT_NO_FATAL_FAILURE(expectProjection(
      decision, alpha->database, remote->database, PairState::RECIPROCAL));

  auto drained = alpha->database;
  for (auto& adjacency : *drained.adjacencies()) {
    if (*adjacency.ifName() == kAlphaFast) {
      adjacency.isOverloaded() = true;
    }
  }
  kvStore.publish(drained, alpha->version + 1);
  ASSERT_NO_FATAL_FAILURE(expectStored(kvStore, drained, alpha->version + 1));
  ASSERT_NO_FATAL_FAILURE(expectForwarding(lab, kBeta));
  ASSERT_NO_FATAL_FAILURE(expectProjection(
      decision, drained, remote->database, PairState::FAST_OVERLOADED));

  kvStore.publish(alpha->database, alpha->version + 2);
  ASSERT_NO_FATAL_FAILURE(
      expectStored(kvStore, alpha->database, alpha->version + 2));
  ASSERT_NO_FATAL_FAILURE(expectForwarding(lab, kAlpha));
  ASSERT_NO_FATAL_FAILURE(expectProjection(
      decision, alpha->database, remote->database, PairState::RECIPROCAL));
}

} // namespace
} // namespace openr::e2e
