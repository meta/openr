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
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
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
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 15s;
constexpr auto kTtl = 4s;
constexpr char kArea[] = "0";
constexpr char kTransit[] = "2001:db8:73:a::/64";
constexpr char kRemote[] = "2001:db8:73:b::/64";
constexpr char kControl[] = "2001:db8:73:c::/64";
constexpr char kAdjR[] = "adj:r";
constexpr char kPrefixR[] = "prefix:r:[2001:db8:73:b::/64]";
constexpr char kIfA[] = "to-a";
constexpr char kIfB[] = "to-b";
constexpr char kAddrA[] = "fe80::73a";
constexpr char kAddrB[] = "fe80::73b";

LinkOptions
firstHop(const char* intf, const char* address) {
  LinkOptions link;
  link.first.interfaceName = intf;
  link.second.addresses = {folly::IPAddress::createNetwork(
      std::string{address} + "/64", -1, /*mask=*/false)};
  return link;
}

Topology
makeTopology(uint16_t& port) {
  NodeOptions dut;
  dut.customizeConfig = [&port](thrift::OpenrConfig& config) {
    port = static_cast<uint16_t>(*config.thrift_server()->kvstore_peer_port());
  };
  return TopologyBuilder{"remote-adjacency-ttl"}
      .realNode("dut", dut)
      .syntheticNode("a")
      .syntheticNode("b")
      .syntheticNode("r")
      .syntheticNode("x")
      .link("dut", "a", firstHop(kIfA, kAddrA))
      .link("dut", "b", firstHop(kIfB, kAddrB))
      .link("a", "r")
      .link("r", "x")
      .link(
          "b",
          "x",
          LinkOptions{.name = "backup", .metric = 4, .first = {}, .second = {}})
      .prefix("x", kTransit)
      .prefix("r", kRemote)
      .prefix("b", kControl)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

thrift::KeyVals
read(KvClient& wire) {
  thrift::Publication result;
  wire.sync_getKvStoreKeyValsArea(result, {kAdjR, kPrefixR}, kArea);
  return std::move(*result.keyVals());
}

void
publish(KvClient& wire, thrift::KeyVals keys) {
  thrift::KeySetParams params;
  params.keyVals() = std::move(keys);
  params.senderId() = "r";
  params.nodeIds() = {"r"};
  thrift::SetKeyValsResult result;
  wire.sync_setKvStoreKeyValues(result, params, kArea);
  ASSERT_TRUE(result.noMergeReasons()->empty());
}

struct Transition {
  bool transit{false};
  bool remote{false};
};

void
expectFibTransition(
    OpenrE2eLab& lab, const char* intf, const char* address, bool restore) {
  const auto deadline = Clock::now() + kTimeout;
  Transition observed;
  while (!observed.transit || !observed.remote) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    ASSERT_GT(remaining, 0ms) << "FibService transition incomplete";
    const auto call = lab.awaitFibServiceCall(remaining);
    ASSERT_TRUE(call) << "FibService transition incomplete";
    EXPECT_EQ(static_cast<int16_t>(thrift::FibClient::OPENR), call->clientId);
    ASSERT_TRUE(call->accepted);
    if (call->method == "deleteUnicastRoutes") {
      const auto& prefixes = call->prefixes;
      EXPECT_EQ(prefixes.end(), std::ranges::find(prefixes, kTransit));
      EXPECT_EQ(prefixes.end(), std::ranges::find(prefixes, kControl));
      if (std::ranges::find(prefixes, kRemote) != prefixes.end()) {
        EXPECT_FALSE(restore);
        observed.remote = true;
      }
    } else if (call->method == "addUnicastRoutes") {
      for (const auto& route : call->routes) {
        const bool transit = *route.dest() == toIpPrefix(kTransit);
        const bool remote = *route.dest() == toIpPrefix(kRemote);
        if (!transit && !remote) {
          continue;
        }
        EXPECT_TRUE(transit || restore);
        ASSERT_EQ(1, route.nextHops()->size());
        const auto& nextHop = *route.nextHops()->front().address();
        EXPECT_EQ(intf, nextHop.ifName().value_or(""));
        EXPECT_EQ(folly::IPAddress{address}, toIPAddress(nextHop));
        observed.transit |= transit;
        observed.remote |= remote && restore;
      }
    } else {
      ADD_FAILURE() << "Unexpected FibService method " << call->method;
    }
  }
}

folly::coro::movable_task<void>
expectAdjacencyExpiry(
    folly::EventBase& evb,
    uint16_t controlPort,
    uint16_t wirePort,
    thrift::Value finite) {
  CtrlClient observer{connect(evb, controlPort)};
  thrift::KeyDumpParams filter;
  filter.keys() = {"^adj:r$"};
  const std::set<std::string> areas{kArea};
  auto subscription =
      co_await observer.co_subscribeAndGetAreaKvStores(filter, areas);
  CO_ASSERT_EQ(1, subscription.response.size());
  CO_ASSERT_TRUE(subscription.response.front().keyVals()->contains(kAdjR));
  auto reader = std::move(subscription.stream).toAsyncGenerator();
  auto wire = KvClient{connect(evb, wirePort)};
  thrift::KeySetParams params;
  params.keyVals() = {{kAdjR, finite}};
  params.senderId() = "r";
  params.nodeIds() = {"r"};
  const auto result = co_await wire.co_setKvStoreKeyValues(params, kArea);
  CO_ASSERT_TRUE(result.noMergeReasons()->empty());
  bool sawFinite = false;
  while (auto next = co_await reader.next()) {
    EXPECT_EQ(kArea, *next->area());
    if (next->keyVals()->contains(kAdjR) &&
        *next->keyVals()->at(kAdjR).version() == *finite.version()) {
      sawFinite = true;
    }
    const auto& expired = *next->expiredKeys();
    if (std::ranges::find(expired, kAdjR) != expired.end()) {
      EXPECT_TRUE(sawFinite);
      co_return;
    }
  }
  ADD_FAILURE() << "OpenrCtrl did not receive the remote adjacency expiry";
}

CO_TEST(
    AdjacencyTtlExpiryE2ETest, ExpiredRemoteAdjacencyReroutesAndRemovesOrigin) {
  uint16_t port{0};
  OpenrE2eLab lab{makeTopology(port)};
  lab.start();
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kTransit, {"a"}, kTimeout));
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kRemote, {"a"}, kTimeout));
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {"b"}, kTimeout));

  folly::EventBase evb;
  auto wire = KvClient{connect(evb, port)};
  const auto baseline = read(wire);
  CO_ASSERT_TRUE(baseline.contains(kAdjR));
  CO_ASSERT_TRUE(baseline.contains(kPrefixR));
  auto finite = baseline.at(kAdjR);
  finite.version() = *finite.version() + 1;
  finite.ttlVersion() = 0;
  finite.ttl() = std::chrono::milliseconds{kTtl}.count();
  lab.startFibServiceObservation();
  folly::ScopedEventBaseThread observer;
  auto& observerEvb = *observer.getEventBase();
  co_await co_withExecutor(
      &observerEvb,
      folly::coro::timeout(
          expectAdjacencyExpiry(observerEvb, lab.controlPort(), port, finite),
          kTimeout));
  expectFibTransition(lab, kIfB, kAddrB, /*restore=*/false);
  EXPECT_TRUE(lab.awaitRouteAbsent(kRemote, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"b"}, 0ms));
  const auto after = read(wire);
  EXPECT_FALSE(after.contains(kAdjR));
  CO_ASSERT_TRUE(after.contains(kPrefixR));
  EXPECT_EQ(*baseline.at(kPrefixR).version(), *after.at(kPrefixR).version());
  EXPECT_EQ(*baseline.at(kPrefixR).value(), *after.at(kPrefixR).value());

  auto restored = baseline.at(kAdjR);
  restored.version() = *restored.version() + 2;
  restored.ttlVersion() = 0;
  restored.ttl() = Constants::kTtlInfinity;
  publish(wire, {{kAdjR, std::move(restored)}});
  expectFibTransition(lab, kIfA, kAddrA, /*restore=*/true);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {"b"}, 0ms));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
