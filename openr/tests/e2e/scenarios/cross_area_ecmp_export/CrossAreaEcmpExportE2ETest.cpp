/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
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
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 15s;
constexpr auto kObserve = 500ms;
constexpr char kDut[] = "dut";
constexpr char kA[] = "alpha";
constexpr char kB[] = "beta";
constexpr char kC[] = "gamma";
constexpr char kAreaA[] = "area-a";
constexpr char kAreaB[] = "area-b";
constexpr char kAreaC[] = "area-c";
constexpr char kTarget[] = "2001:db8:70::/64";
constexpr char kMarker[] = "2001:db8:70:1::/64";

Topology
makeTopology(uint16_t& port) {
  NodeOptions dut;
  dut.areas = {kAreaA, kAreaB, kAreaC};
  dut.customizeConfig = [&port](thrift::OpenrConfig& config) {
    port = static_cast<uint16_t>(*config.thrift_server()->kvstore_peer_port());
  };
  TopologyBuilder builder{"cross-area-ecmp-export"};
  builder.realNode(kDut, dut);
  for (const auto& [peer, area] :
       {std::pair{kA, kAreaA}, std::pair{kB, kAreaB}, std::pair{kC, kAreaC}}) {
    NodeOptions node;
    node.areas = {area};
    LinkOptions link;
    link.area = area;
    link.name = peer;
    builder.syntheticNode(peer, node).link(kDut, peer, link);
  }
  return builder.prefix(kA, kTarget, PrefixOptions{.area = kAreaA, .tags = {}})
      .prefix(kB, kTarget, PrefixOptions{.area = kAreaB, .tags = {}})
      .build();
}

KvClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

uint16_t
peerPort(KvClient& dut, const char* area, const char* peer) {
  thrift::PeersMap peers;
  dut.sync_getKvStorePeersArea(peers, area);
  if (!peers.contains(peer) || *peers.at(peer).peerAddr() != "::1") {
    throw std::runtime_error(std::string{"Missing loopback peer: "} + peer);
  }
  return static_cast<uint16_t>(*peers.at(peer).ctrlPort());
}

std::optional<thrift::Value>
read(KvClient& peer, const char* area, const char* origin) {
  const auto key =
      PrefixKey(origin, folly::IPAddress::createNetwork(kTarget), area)
          .getPrefixKeyV2();
  thrift::Publication reply;
  peer.sync_getKvStoreKeyValsArea(reply, {key}, area);
  const auto it = reply.keyVals()->find(key);
  if (it == reply.keyVals()->end()) {
    return std::nullopt;
  }
  return it->second;
}

thrift::PrefixDatabase
decode(const thrift::Value& value) {
  apache::thrift::CompactSerializer serializer;
  return readThriftObjStr<thrift::PrefixDatabase>(
      value.value().value(), serializer);
}

void
expectLiveExport(const thrift::Value& value) {
  const auto db = decode(value);
  EXPECT_EQ(kDut, *value.originatorId());
  EXPECT_EQ(kDut, *db.thisNodeName());
  EXPECT_FALSE(*db.deletePrefix());
  ASSERT_EQ(1, db.prefixEntries()->size());
  const auto& entry = db.prefixEntries()->front();
  EXPECT_EQ(toIpPrefix(kTarget), *entry.prefix());
  EXPECT_EQ(thrift::PrefixType::RIB, *entry.type());
  EXPECT_EQ(std::vector<std::string>{kAreaA}, *entry.area_stack());
}

TEST(
    CrossAreaEcmpExportE2ETest,
    ExcludesBothNextHopAreasAndTombstonesOnRestore) {
  uint16_t port{0};
  OpenrE2eLab lab{makeTopology(port)};
  lab.start();
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kA, kB}, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kC, kTarget, /*isAdvertised=*/true, kTimeout));

  folly::EventBase evb;
  auto dut = connect(evb, port);
  auto beta = connect(evb, peerPort(dut, kAreaB, kB));
  auto gamma = connect(evb, peerPort(dut, kAreaC, kC));
  const auto gammaExport = read(gamma, kAreaC, kDut);
  ASSERT_TRUE(gammaExport);
  ASSERT_NO_FATAL_FAILURE(expectLiveExport(*gammaExport));
  const auto betaOrigin = read(dut, kAreaB, kB);
  ASSERT_TRUE(betaOrigin);
  ASSERT_FALSE(*decode(*betaOrigin).deletePrefix());

  lab.advertisePrefix(kC, kMarker, PrefixOptions{.area = kAreaC, .tags = {}});
  for (const auto* peer : {kA, kB}) {
    ASSERT_TRUE(
        lab.awaitPeerPrefix(peer, kMarker, /*isAdvertised=*/true, kTimeout))
        << peer;
    EXPECT_FALSE(
        lab.awaitPeerPrefix(peer, kTarget, /*isAdvertised=*/true, kObserve))
        << peer;
  }

  lab.setLinkMetric(kB, kDut, 50);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kA}, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kB, kTarget, /*isAdvertised=*/true, kTimeout));
  const auto betaExport = read(beta, kAreaB, kDut);
  ASSERT_TRUE(betaExport);
  ASSERT_NO_FATAL_FAILURE(expectLiveExport(*betaExport));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kMarker, {kC}, 0ms));

  lab.setLinkMetric(kB, kDut, 1);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kA, kB}, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kB, kTarget, /*isAdvertised=*/false, kTimeout));
  const auto betaTombstone = read(beta, kAreaB, kDut);
  ASSERT_TRUE(betaTombstone);
  EXPECT_GT(*betaTombstone->version(), *betaExport->version());
  EXPECT_TRUE(*decode(*betaTombstone).deletePrefix());

  const auto gammaAfter = read(gamma, kAreaC, kDut);
  ASSERT_TRUE(gammaAfter);
  EXPECT_EQ(*gammaExport->version(), *gammaAfter->version());
  EXPECT_EQ(
      gammaExport->value().to_optional(), gammaAfter->value().to_optional());
  const auto betaAfter = read(dut, kAreaB, kB);
  ASSERT_TRUE(betaAfter);
  EXPECT_EQ(*betaOrigin->version(), *betaAfter->version());
  EXPECT_EQ(
      betaOrigin->value().to_optional(), betaAfter->value().to_optional());
  EXPECT_TRUE(lab.awaitNeighborState(kB, "ESTABLISHED", kObserve));
}

} // namespace
} // namespace openr::e2e
