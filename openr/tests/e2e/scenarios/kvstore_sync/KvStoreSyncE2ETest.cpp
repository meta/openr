/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using namespace std::chrono_literals;

constexpr auto kConvergence = 20s;
constexpr auto kNoEchoWindow = 750ms;
constexpr auto kSampleInterval = 20ms;
constexpr int kRpcTimeoutMs{2000};
constexpr char kDut[] = "dut";
constexpr char kAreaA[] = "A";
constexpr char kAreaB[] = "B";
constexpr char kAlpha[] = "alpha";
constexpr char kZeta[] = "zeta";
constexpr char kRemote[] = "remote";

struct Peer {
  const char* name;
  const char* area;
};

Topology
makeTopology(
    std::int32_t& port,
    std::vector<std::string> areas,
    std::initializer_list<Peer> peers) {
  NodeOptions router;
  router.areas = std::move(areas);
  router.customizeConfig = [&port](thrift::OpenrConfig& config) {
    port = config.thrift_server()->kvstore_peer_port().value();
  };
  TopologyBuilder builder{"kvstore-sync"};
  builder.router(kDut, router);
  for (const auto& peer : peers) {
    NodeOptions node;
    node.areas = {peer.area};
    LinkOptions link;
    link.name = peer.name;
    link.area = peer.area;
    builder.peer(peer.name, node).link(kDut, peer.name, link);
  }
  return builder.build();
}

KvClient
connect(folly::EventBase& evb, const std::string& address, std::int32_t port) {
  auto socket = folly::AsyncSocket::newSocket(
      &evb, address, static_cast<std::uint16_t>(port), kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

KvClient
connectPeer(folly::EventBase& evb, const thrift::PeerSpec& spec) {
  if (*spec.peerAddr() != "::1" || *spec.ctrlPort() <= 0 ||
      *spec.ctrlPort() > 65535) {
    throw std::logic_error("Expected a local synthetic KvStore endpoint");
  }
  return connect(evb, *spec.peerAddr(), *spec.ctrlPort());
}

/* Pace reads of the public snapshot API with an event-loop timer. */
template <class Predicate>
bool
awaitSnapshot(std::chrono::milliseconds timeout, Predicate ready) {
  const auto deadline = Clock::now() + timeout;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&]() noexcept { evb.terminateLoopSoon(); });
  while (true) {
    if (ready()) {
      return true;
    }
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(kSampleInterval, remaining))) {
      throw std::runtime_error("Could not schedule KvStore snapshot probe");
    }
    evb.loopForever();
  }
}

thrift::PeersMap
getPeers(KvClient& client, const std::string& area) {
  thrift::PeersMap peers;
  client.sync_getKvStorePeersArea(peers, area);
  return peers;
}

std::optional<thrift::PeerSpec>
awaitPeer(KvClient& client, const Peer& peer) {
  std::optional<thrift::PeerSpec> spec;
  awaitSnapshot(kConvergence, [&] {
    const auto peers = getPeers(client, peer.area);
    const auto it = peers.find(peer.name);
    if (it == peers.end() ||
        *it->second.state() != thrift::KvStorePeerState::INITIALIZED) {
      return false;
    }
    spec = it->second;
    return true;
  });
  return spec;
}

std::optional<thrift::Value>
getKey(KvClient& client, const std::string& area, const std::string& key) {
  thrift::Publication reply;
  client.sync_getKvStoreKeyValsArea(reply, {key}, area);
  EXPECT_EQ(area, *reply.area());
  const auto it = reply.keyVals()->find(key);
  if (it == reply.keyVals()->end()) {
    return std::nullopt;
  }
  return it->second;
}

thrift::KeySetParams
publication(
    const std::string& sender, const std::string& key, thrift::Value value) {
  thrift::KeySetParams params;
  params.keyVals()->emplace(key, std::move(value));
  params.nodeIds() = {sender};
  params.senderId() = sender;
  return params;
}

TEST(KvStoreSyncE2ETest, FloodsToSameAreaPeerAndDoesNotEchoToSender) {
  constexpr char kKey[] = "e2e:area-scoped";
  std::int32_t port{0};
  OpenrE2eLab lab{makeTopology(
      port,
      {kAreaA, kAreaB},
      {{kAlpha, kAreaA}, {kZeta, kAreaA}, {kRemote, kAreaB}})};
  lab.start();
  ASSERT_GT(port, 0);
  folly::EventBase evb;
  auto dut = connect(evb, "::1", port);
  const auto alphaSpec = awaitPeer(dut, {kAlpha, kAreaA});
  const auto zetaSpec = awaitPeer(dut, {kZeta, kAreaA});
  const auto remoteSpec = awaitPeer(dut, {kRemote, kAreaB});
  ASSERT_TRUE(alphaSpec) << kAlpha;
  ASSERT_TRUE(zetaSpec) << kZeta;
  ASSERT_TRUE(remoteSpec) << kRemote;
  auto alpha = connectPeer(evb, *alphaSpec);
  auto zeta = connectPeer(evb, *zetaSpec);
  auto remote = connectPeer(evb, *remoteSpec);
  ASSERT_FALSE(getKey(alpha, kAreaA, kKey));
  ASSERT_FALSE(getKey(zeta, kAreaA, kKey));
  ASSERT_FALSE(getKey(remote, kAreaB, kKey));
  ASSERT_FALSE(getKey(dut, kAreaA, kKey));
  ASSERT_FALSE(getKey(dut, kAreaB, kKey));

  /* Only the DUT gets the publication. Each peer's map starts without kKey. */
  const auto a = createThriftValue(1, kAlpha, "area-a");
  dut.sync_setKvStoreKeyVals(publication(kAlpha, kKey, a), kAreaA);
  EXPECT_EQ(std::optional{a}, getKey(dut, kAreaA, kKey));
  ASSERT_TRUE(awaitSnapshot(kConvergence, [&] {
    return getKey(zeta, kAreaA, kKey) == a;
  })) << kZeta;
  EXPECT_FALSE(awaitSnapshot(kNoEchoWindow, [&] {
    const bool echoed = getKey(alpha, kAreaA, kKey).has_value();
    const bool crossed = getKey(remote, kAreaB, kKey).has_value();
    if (echoed || crossed) {
      ADD_FAILURE() << "Unexpected peer copy: sender=" << echoed
                    << ", other area=" << crossed;
    }
    return echoed || crossed;
  }));
  EXPECT_FALSE(getKey(dut, kAreaB, kKey));

  const auto b = createThriftValue(2, kRemote, "area-b");
  dut.sync_setKvStoreKeyVals(publication(kRemote, kKey, b), kAreaB);
  EXPECT_EQ(std::optional{a}, getKey(dut, kAreaA, kKey));
  EXPECT_EQ(std::optional{b}, getKey(dut, kAreaB, kKey));
}

TEST(KvStoreSyncE2ETest, VersionWinsBeforeOriginatorAndHashDescribesWinner) {
  constexpr char kKey[] = "e2e:merge-winner";
  std::int32_t port{0};
  OpenrE2eLab lab{
      makeTopology(port, {kAreaA}, {{kAlpha, kAreaA}, {kZeta, kAreaA}})};
  lab.start();
  ASSERT_GT(port, 0);
  folly::EventBase evb;
  auto dut = connect(evb, "::1", port);
  ASSERT_TRUE(awaitPeer(dut, {kAlpha, kAreaA}));
  ASSERT_TRUE(awaitPeer(dut, {kZeta, kAreaA}));

  const auto check = [&](const char* sender,
                         const thrift::Value& input,
                         const thrift::Value& winner,
                         std::optional<thrift::KvStoreNoMergeReason> reason) {
    auto outgoing = input;
    outgoing.hash().reset();
    thrift::SetKeyValsResult result;
    dut.sync_setKvStoreKeyValues(
        result, publication(sender, kKey, std::move(outgoing)), kAreaA);
    if (reason) {
      ASSERT_EQ(1, result.noMergeReasons()->size());
      EXPECT_EQ(*reason, result.noMergeReasons()->at(kKey));
    } else {
      EXPECT_TRUE(result.noMergeReasons()->empty());
    }
    EXPECT_EQ(std::optional{winner}, getKey(dut, kAreaA, kKey));
  };

  using Reason = thrift::KvStoreNoMergeReason;
  const auto a1 = createThriftValue(1, kAlpha, "first");
  const auto z1 = createThriftValue(1, kZeta, "originator-wins");
  const auto a2 = createThriftValue(2, kAlpha, "version-wins");
  check(kAlpha, a1, a1, std::nullopt);
  check(kZeta, z1, z1, std::nullopt);
  check(kAlpha, a2, a2, std::nullopt);
  check(kZeta, z1, a2, Reason::OLD_VERSION);
  check(kAlpha, a2, a2, Reason::NO_NEED_TO_UPDATE);

  thrift::KeyDumpParams filter;
  filter.keys() = {"^e2e:merge-winner$"};
  thrift::Publication hashes;
  dut.sync_getKvStoreHashFilteredArea(hashes, filter, kAreaA);
  EXPECT_EQ(kAreaA, *hashes.area());
  auto metadata = a2;
  metadata.value().reset();
  EXPECT_EQ((thrift::KeyVals{{kKey, metadata}}), *hashes.keyVals());
}

TEST(KvStoreSyncE2ETest, ReturningPeerExchangesKeysLearnedWhileDisconnected) {
  constexpr char kPeerOnly[] = "e2e:peer-during-outage";
  constexpr char kDutOnly[] = "e2e:dut-during-outage";
  std::int32_t port{0};
  OpenrE2eLab lab{
      makeTopology(port, {kAreaA}, {{kAlpha, kAreaA}, {kZeta, kAreaA}})};
  lab.start();
  ASSERT_GT(port, 0);
  folly::EventBase evb;
  auto dut = connect(evb, "::1", port);
  const auto alphaSpec = awaitPeer(dut, {kAlpha, kAreaA});
  const auto zetaSpec = awaitPeer(dut, {kZeta, kAreaA});
  ASSERT_TRUE(alphaSpec);
  ASSERT_TRUE(zetaSpec);
  auto alpha = connectPeer(evb, *alphaSpec);
  auto zeta = connectPeer(evb, *zetaSpec);

  lab.setLinkState(kAlpha, /*isUp=*/false);
  ASSERT_TRUE(awaitSnapshot(
      kConvergence, [&] { return !getPeers(dut, kAreaA).contains(kAlpha); }));
  ASSERT_TRUE(awaitPeer(dut, {kZeta, kAreaA}));

  const auto peerOnly = createThriftValue(1, kAlpha, "retained-by-alpha");
  alpha.sync_setKvStoreKeyVals(
      publication(kAlpha, kPeerOnly, peerOnly), kAreaA);
  EXPECT_EQ(std::optional{peerOnly}, getKey(alpha, kAreaA, kPeerOnly));
  ASSERT_FALSE(getKey(dut, kAreaA, kPeerOnly));

  const auto dutOnly = createThriftValue(1, kDut, "learned-during-outage");
  thrift::KeySetParams local;
  local.keyVals()->emplace(kDutOnly, dutOnly);
  dut.sync_setKvStoreKeyVals(local, kAreaA);
  ASSERT_TRUE(awaitSnapshot(kConvergence, [&] {
    return getKey(zeta, kAreaA, kDutOnly) == dutOnly;
  })) << kZeta;
  ASSERT_FALSE(getKey(alpha, kAreaA, kDutOnly));

  lab.setLinkState(kAlpha, /*isUp=*/true);
  ASSERT_TRUE(awaitPeer(dut, {kAlpha, kAreaA}));
  EXPECT_EQ(std::optional{peerOnly}, getKey(dut, kAreaA, kPeerOnly));
  EXPECT_TRUE(awaitSnapshot(kConvergence, [&] {
    return getKey(alpha, kAreaA, kDutOnly) == dutOnly;
  })) << kAlpha;
}

} // namespace
} // namespace openr::e2e
