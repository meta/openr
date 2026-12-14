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

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kDeadline = 20s;
constexpr int kRpcTimeoutMs = 2000;
constexpr char kArea[] = "0";
constexpr char kDut[] = "leaf-dut";
constexpr char kSource[] = "leaf-source";
constexpr char kFabricPeer[] = "spine-observer";
constexpr char kExternalPeer[] = "border-observer";
constexpr char kBootPrefix[] = "2001:db8:81::/64";
constexpr char kLivePrefix[] = "2001:db8:82::/64";
constexpr char kRouteFilter[] = "^prefix:leaf-source:.*$";
constexpr char kKvFilter[] = "^e2e:leaf:matched:.*$";
constexpr char kPrefixOnly[] = "e2e:leaf:matched:prefix-only";
constexpr char kOriginOnly[] = "e2e:leaf:origin-only";
constexpr char kMarker[] = "e2e:leaf:marker";

enum class Mode { Unscoped, FabricScoped };

Topology
makeTopology(Mode mode, int32_t& port) {
  NodeOptions dut;
  dut.customizeConfig = [mode, &port](thrift::OpenrConfig& config) {
    port = *config.thrift_server()->kvstore_peer_port();
    if (mode == Mode::FabricScoped) {
      thrift::FabricConfig fabric;
      fabric.fabric_name() = "e2e-fabric";
      fabric.fabric_leaf_regexes() = {"^leaf-(dut|source)$"};
      fabric.fabric_spine_regexes() = {"^spine-observer$"};
      config.fabric_config() = std::move(fabric);
    }
  };
  TopologyBuilder builder{"kvstore-leaf"};
  builder.router(kDut, dut);
  for (const auto* peer : {kSource, kFabricPeer, kExternalPeer}) {
    builder.peer(peer).link(kDut, peer);
  }
  return builder.build();
}

KvClient
connect(folly::EventBase& evb, int32_t port) {
  if (port <= 0 || port > 65535) {
    throw std::logic_error("Expected a valid loopback KvStore port");
  }
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(
          &evb, "::1", static_cast<uint16_t>(port), kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return KvClient{std::move(channel)};
}

KvClient
connectPeer(folly::EventBase& evb, const thrift::PeerSpec& peer) {
  if (*peer.peerAddr() != "::1") {
    throw std::logic_error("Expected a loopback KvStore peer");
  }
  return connect(evb, *peer.ctrlPort());
}

/* Pace bounded probes of the synchronous snapshot RPC. */
template <typename Predicate>
bool
awaitSnapshot(Predicate ready) {
  const auto deadline = Clock::now() + kDeadline;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&]() noexcept { evb.terminateLoopSoon(); });
  while (!ready()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(20ms, remaining))) {
      throw std::runtime_error("Could not schedule KvStore snapshot probe");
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

struct Batch {
  std::string routeKey;
  std::vector<std::string> keys;
  thrift::KeyVals values;
};

Batch
makeBatch(const char* prefix, int64_t version, const std::string& phase) {
  auto [routeKey, routeValue] = createPrefixKeyValue(
      kSource, version, toIpPrefix(prefix), kArea, /*withdraw=*/false);
  return {
      routeKey,
      {routeKey, kPrefixOnly, kOriginOnly, kMarker},
      {{routeKey, std::move(routeValue)},
       {kPrefixOnly,
        createThriftValue(version, kExternalPeer, phase + "-prefix")},
       {kOriginOnly,
        createThriftValue(version, kSource, phase + "-originator")},
       {kMarker,
        createThriftValue(version, kExternalPeer, phase + "-marker")}}};
}

void
publish(KvClient& dut, const Batch& batch) {
  thrift::KeySetParams params;
  params.keyVals() = batch.values;
  params.nodeIds() = {kSource};
  params.senderId() = kSource;
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, params, kArea);
  EXPECT_TRUE(result.noMergeReasons()->empty());
}

thrift::KeyVals
readKeys(KvClient& client, const Batch& batch) {
  thrift::Publication reply;
  client.sync_getKvStoreKeyValsArea(reply, batch.keys, kArea);
  EXPECT_EQ(kArea, *reply.area());
  return std::move(*reply.keyVals());
}

thrift::KeyVals
readDump(
    KvClient& dut, const thrift::KeyDumpParams& request, const Batch& batch) {
  thrift::Publication reply;
  dut.sync_getKvStoreKeyValsFilteredArea(reply, request, kArea);
  EXPECT_EQ(kArea, *reply.area());
  if (request.keyValHashes().has_value()) {
    EXPECT_EQ(
        std::optional{std::vector<std::string>{}},
        reply.tobeUpdatedKeys().to_optional());
  }
  thrift::KeyVals selected;
  for (const auto& key : batch.keys) {
    const auto it = reply.keyVals()->find(key);
    if (it != reply.keyVals()->end()) {
      selected.emplace(key, it->second);
    }
  }
  return selected;
}

thrift::KeyVals
peerView(const Batch& batch, bool hideFabricRoute) {
  auto expected = batch.values;
  if (hideFabricRoute) {
    expected.erase(batch.routeKey);
  }
  return expected;
}

void
expectInitialDump(
    KvClient& dut, const Batch& batch, const char* peer, bool scoped) {
  SCOPED_TRACE(peer);
  thrift::KeyDumpParams request;
  request.senderId() = peer;
  auto knownHash = batch.values.at(kPrefixOnly);
  knownHash.value().reset();
  request.keyValHashes() = thrift::KeyVals{{kPrefixOnly, knownHash}};

  auto expected = peerView(batch, scoped);
  expected.erase(kPrefixOnly);
  EXPECT_EQ(expected, readDump(dut, request, batch));
}

void
expectQueryFilters(
    KvClient& dut, const Batch& batch, const char* peer, bool scoped) {
  SCOPED_TRACE(peer);
  thrift::KeyDumpParams request;
  request.senderId() = peer;
  request.keys() = {kRouteFilter, kKvFilter};
  request.originatorIds() = {kSource};

  auto expected = peerView(batch, scoped);
  expected.erase(kMarker);
  EXPECT_EQ(expected, readDump(dut, request, batch));

  request.oper() = thrift::FilterOperator::AND;
  expected.erase(kPrefixOnly);
  expected.erase(kOriginOnly);
  EXPECT_EQ(expected, readDump(dut, request, batch));
}

void
expectIncremental(
    KvClient& peer, const Batch& batch, const char* name, bool scoped) {
  SCOPED_TRACE(name);
  thrift::KeyVals observed;
  /* The marker and test keys share one publication. The synthetic peer's
   * exact-key read takes a snapshot after the whole write has been applied. */
  ASSERT_TRUE(awaitSnapshot([&] {
    observed = readKeys(peer, batch);
    const auto it = observed.find(kMarker);
    return it != observed.end() && it->second == batch.values.at(kMarker);
  }));
  EXPECT_EQ(peerView(batch, scoped), observed);
}

bool
awaitFibWrite(OpenrE2eLab& lab, const std::string& prefix) {
  const auto deadline = Clock::now() + kDeadline;
  while (Clock::now() < deadline) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    const auto call = lab.awaitFibServiceCall(remaining);
    if (!call) {
      return false;
    }
    if (call->accepted &&
        std::ranges::find(call->prefixes, prefix) != call->prefixes.end()) {
      return true;
    }
  }
  return false;
}

class KvStoreFabricScopeE2ETest : public testing::TestWithParam<Mode> {};

TEST_P(KvStoreFabricScopeE2ETest, FullSyncDumpAndLiveFloodRespectPeerScope) {
  const bool scoped = GetParam() == Mode::FabricScoped;
  int32_t port{0};
  OpenrE2eLab lab{makeTopology(GetParam(), port)};
  lab.start();
  folly::EventBase evb;
  auto dut = connect(evb, port);
  thrift::PeersMap peers;
  ASSERT_TRUE(awaitSnapshot([&] {
    dut.sync_getKvStorePeersArea(peers, kArea);
    return initialized(peers, kSource) && initialized(peers, kFabricPeer) &&
        initialized(peers, kExternalPeer);
  }));
  auto fabricPeer = connectPeer(evb, peers.at(kFabricPeer));
  auto externalPeer = connectPeer(evb, peers.at(kExternalPeer));
  lab.startFibServiceObservation();

  const auto boot = makeBatch(kBootPrefix, 1, "initial");
  publish(dut, boot);
  EXPECT_EQ(boot.values, readKeys(dut, boot));
  expectInitialDump(dut, boot, kFabricPeer, /*scoped=*/false);
  expectInitialDump(dut, boot, kExternalPeer, scoped);
  expectQueryFilters(dut, boot, kFabricPeer, /*scoped=*/false);
  expectQueryFilters(dut, boot, kExternalPeer, scoped);
  ASSERT_TRUE(awaitFibWrite(lab, kBootPrefix));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kBootPrefix, {kSource}, 0ms));

  const auto live = makeBatch(kLivePrefix, 2, "incremental");
  publish(dut, live);
  EXPECT_EQ(live.values, readKeys(dut, live));
  expectIncremental(fabricPeer, live, kFabricPeer, /*scoped=*/false);
  expectIncremental(externalPeer, live, kExternalPeer, scoped);
  ASSERT_TRUE(awaitFibWrite(lab, kLivePrefix));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kLivePrefix, {kSource}, 0ms));
}

INSTANTIATE_TEST_SUITE_P(
    FabricScope,
    KvStoreFabricScopeE2ETest,
    testing::Values(Mode::Unscoped, Mode::FabricScoped),
    [](const testing::TestParamInfo<Mode>& info) {
      return info.param == Mode::Unscoped ? "Unscoped" : "FabricScoped";
    });

} // namespace
} // namespace openr::e2e
