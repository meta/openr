/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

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
#include <openr/tests/e2e/MultiNodeLab.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Node = MultiNodeLab::Node;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 10s;
constexpr char kArea[] = "0";
constexpr char kA[] = "bbf01-sp001.test";
constexpr char kB[] = "bbf01-ld001.test";
constexpr char kE[] = "eb01.test";
constexpr char kFabric[] = "bbf01.test";
constexpr char kPrefix[] = "2001:db8:bbf::/48";
constexpr char kAdjKey[] = "adj:bbf01.test";
constexpr char kPrefixKey[] = "prefix:bbf01.test:[2001:db8:bbf::/48]";
constexpr const char* kVirtualKeys[] = {kAdjKey, kPrefixKey};
constexpr char kMarker[] = "test:bbf-writer-handoff";

thrift::FabricConfig
fabricConfig() {
  thrift::FabricConfig config;
  config.fabric_name() = kFabric;
  config.fabric_prefixes() = {kPrefix};
  config.fabric_spine_regexes() = {R"(^bbf01-sp001\.test$)"};
  config.fabric_leaf_regexes() = {R"(^bbf01-ld001\.test$)"};
  config.fabric_interface_regexes() = {"^a-b$", "^b-a$"};
  return config;
}

std::shared_ptr<FakeKvStoreHandler>
externalStore() {
  const auto reverse =
      createAdjacency(kFabric, "s-b", "b-s", "fe80::c", "0.0.0.0", 1, 0);
  const auto db = createAdjDb(kE, {reverse}, 0, /*overLoadBit=*/false, kArea);
  apache::thrift::CompactSerializer serializer;
  return std::make_shared<FakeKvStoreHandler>(
      kE,
      thrift::KeyVals{{
          std::string{"adj:"} + kE,
          createThriftValue(
              1,
              kE,
              writeThriftObjStr(db, serializer),
              Constants::kTtlInfinity),
      }},
      kArea);
}

KvClient
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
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
      throw std::runtime_error("Could not schedule BBF KvStore observation");
    }
    evb.loopForever();
  }
  return true;
}

bool
peerIs(KvClient& client, const char* name, bool up) {
  thrift::PeersMap peers;
  client.sync_getKvStorePeersArea(peers, kArea);
  const auto it = peers.find(name);
  return up ? it != peers.end() &&
          *it->second.state() == thrift::KvStorePeerState::INITIALIZED
            : it == peers.end();
}

thrift::KeyVals
readKeys(KvClient& client, const std::vector<std::string>& keys) {
  thrift::Publication reply;
  client.sync_getKvStoreKeyValsArea(reply, keys, kArea);
  EXPECT_EQ(kArea, *reply.area());
  return std::move(*reply.keyVals());
}

bool
hasWriter(const thrift::KeyVals& keys, const char* writer) {
  return std::ranges::all_of(kVirtualKeys, [&](const char* key) {
    const auto it = keys.find(key);
    return it != keys.end() && it->second.value().has_value() &&
        *it->second.ttl() > 0 && *it->second.originatorId() == writer;
  });
}

bool
matchesPair(
    const thrift::KeyVals& expected,
    const thrift::KeyVals& actual,
    bool exact) {
  return std::ranges::all_of(kVirtualKeys, [&](const char* key) {
    const auto it = actual.find(key);
    if (it == actual.end() || !it->second.value() || *it->second.ttl() <= 0) {
      return false;
    }
    const auto& prior = expected.at(key);
    return *prior.value() == *it->second.value() &&
        (!exact ||
         (*prior.version() == *it->second.version() &&
          *prior.originatorId() == *it->second.originatorId()));
  });
}

void
expectNextWriter(
    KvClient& eb,
    const char* writer,
    const thrift::KeyVals& previous,
    thrift::KeyVals& current) {
  SCOPED_TRACE(writer);
  bool retained{true};
  ASSERT_TRUE(awaitSnapshot([&] {
    current = readKeys(eb, {kAdjKey, kPrefixKey});
    retained = matchesPair(previous, current, /*exact=*/false);
    return !retained ||
        (hasWriter(current, writer) &&
         *current.at(kAdjKey).version() > *previous.at(kAdjKey).version() &&
         *current.at(kPrefixKey).version() >
             *previous.at(kPrefixKey).version());
  })) << "E did not receive both newer virtual keys";
  ASSERT_TRUE(retained) << "E lost a virtual key or its payload changed";
}

void
expectPayloads(const thrift::KeyVals& baseline) {
  apache::thrift::CompactSerializer serializer;
  const auto db = readThriftObjStr<thrift::AdjacencyDatabase>(
      *baseline.at(kAdjKey).value(), serializer);
  EXPECT_EQ(kFabric, *db.thisNodeName());
  EXPECT_EQ(kArea, *db.area());
  ASSERT_EQ(1, db.adjacencies()->size());
  const auto& edge = db.adjacencies()->front();
  EXPECT_EQ(kE, *edge.otherNodeName());
  EXPECT_EQ("b-s", *edge.ifName());
  EXPECT_EQ("s-b", *edge.otherIfName());
  EXPECT_EQ("fe80::d", toString(*edge.nextHopV6()));

  const auto prefix = readThriftObjStr<thrift::PrefixDatabase>(
      *baseline.at(kPrefixKey).value(), serializer);
  EXPECT_EQ(kFabric, *prefix.thisNodeName());
  EXPECT_FALSE(*prefix.deletePrefix());
  ASSERT_EQ(1, prefix.prefixEntries()->size());
  EXPECT_EQ(toIpPrefix(kPrefix), *prefix.prefixEntries()->front().prefix());
}

void
expectLiveFlood(
    KvClient& leaf,
    KvClient& eb,
    int64_t version,
    const thrift::KeyVals& pair) {
  thrift::KeySetParams request;
  request.keyVals()->emplace(
      kMarker,
      createThriftValue(version, kB, "marker", Constants::kTtlInfinity));
  thrift::SetKeyValsResult result;
  leaf.sync_setKvStoreKeyValues(result, request, kArea);
  ASSERT_TRUE(result.noMergeReasons()->empty());
  thrift::KeyVals observed;
  ASSERT_TRUE(awaitSnapshot([&] {
    observed = readKeys(eb, {kMarker, kAdjKey, kPrefixKey});
    const auto marker = observed.find(kMarker);
    return marker != observed.end() && *marker->second.version() == version;
  })) << "E did not receive B's fresh marker";
  EXPECT_TRUE(matchesPair(pair, observed, /*exact=*/true));
}

TEST(BbfWriterHandoffE2ETest, TransfersAndReturnsBothVirtualKeys) {
  MultiNodeLab lab{{kA, kB, kE, externalStore()}, fabricConfig()};
  folly::EventBase evb;
  auto a = connect(evb, lab.kvStorePort(Node::A));
  auto b = connect(evb, lab.kvStorePort(Node::B));
  auto e = connect(evb, lab.kvStorePort(Node::S));
  ASSERT_TRUE(awaitSnapshot([&] {
    return peerIs(a, kB, /*up=*/true) && peerIs(b, kA, /*up=*/true);
  }));

  lab.bringUpExternalLink();
  thrift::KeyVals fromA;
  ASSERT_TRUE(awaitSnapshot([&] {
    fromA = readKeys(e, {kAdjKey, kPrefixKey});
    return hasWriter(fromA, kA) && peerIs(b, kE, /*up=*/true) &&
        matchesPair(fromA, readKeys(b, {kAdjKey, kPrefixKey}), /*exact=*/true);
  }));
  ASSERT_NO_FATAL_FAILURE(expectPayloads(fromA));

  /* Close B's transit peer before A can send a carrier-down update to B. */
  lab.cutTransitAt(Node::B);
  ASSERT_TRUE(awaitSnapshot([&] { return peerIs(b, kA, /*up=*/false); }));
  lab.cutTransitAt(Node::A);
  thrift::KeyVals fromB;
  ASSERT_NO_FATAL_FAILURE(expectNextWriter(e, kB, fromA, fromB));
  ASSERT_NO_FATAL_FAILURE(expectLiveFlood(b, e, 1, fromB));

  ASSERT_TRUE(awaitSnapshot([&] { return peerIs(a, kB, /*up=*/false); }));
  ASSERT_TRUE(peerIs(a, kE, /*up=*/false));
  const auto isolated = readKeys(a, {kAdjKey, kPrefixKey});
  for (const auto* key : kVirtualKeys) {
    const auto it = isolated.find(key);
    ASSERT_TRUE(
        it == isolated.end() ||
        *it->second.version() < *fromB.at(key).version())
        << key;
  }

  /* E's reverse adjacency names only B's port, so this lane cannot elect A. */
  lab.setSyncLane(/*isUp=*/true);
  ASSERT_TRUE(awaitSnapshot([&] {
    return peerIs(a, kE, /*up=*/true) &&
        matchesPair(fromB, readKeys(a, {kAdjKey, kPrefixKey}), /*exact=*/true);
  })) << "A must full-sync both B versions before transit returns";
  ASSERT_TRUE(peerIs(a, kB, /*up=*/false));
  ASSERT_TRUE(peerIs(b, kA, /*up=*/false));
  lab.setSyncLane(/*isUp=*/false);
  ASSERT_TRUE(awaitSnapshot([&] { return peerIs(a, kE, /*up=*/false); }));
  ASSERT_NO_FATAL_FAILURE(expectLiveFlood(b, e, 2, fromB));

  lab.setTransitLink(/*isUp=*/true);
  thrift::KeyVals returned;
  ASSERT_NO_FATAL_FAILURE(expectNextWriter(e, kA, fromB, returned));
  ASSERT_TRUE(awaitSnapshot([&] {
    return peerIs(a, kB, /*up=*/true) && peerIs(b, kA, /*up=*/true) &&
        matchesPair(
               returned, readKeys(a, {kAdjKey, kPrefixKey}), /*exact=*/true) &&
        matchesPair(
               returned, readKeys(b, {kAdjKey, kPrefixKey}), /*exact=*/true);
  }));
  ASSERT_NO_FATAL_FAILURE(expectLiveFlood(b, e, 3, returned));
}

} // namespace
} // namespace openr::e2e
