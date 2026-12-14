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
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;
using Kv = apache::thrift::Client<thrift::KvStoreService>;

constexpr char kArea[] = "rb-plane";
constexpr char kDut[] = "dut";
constexpr char kReturning[] = "returning";
constexpr char kHealthy[] = "healthy";
constexpr char kHealthyIf[] = "to-healthy";
constexpr char kHealthyAddress[] = "fe80::22";
constexpr char kRetained[] = "2001:db8:180::/64";
constexpr char kControl[] = "2001:db8:181::/64";
constexpr char kGraceMarker[] = "2001:db8:182::/64";
constexpr char kRecoveredMarker[] = "2001:db8:183::/64";
constexpr char kDuringGrace[] = "2001:db8:184::/64";
constexpr char kLive[] = "2001:db8:185::/64";
constexpr auto kTimeout = 25s;
constexpr auto kGraceWork = 12s;
constexpr auto kReturnWork = 8s;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kArea};
  dut.customizeConfig = [](thrift::OpenrConfig& cfg) {
    /* The synthetic peer has a 10-second heartbeat and a 30-second hold. */
    cfg.spark_config()->hold_time_s() = 18;
    cfg.spark_config()->graceful_restart_time_s() = 22;
    cfg.enable_rib_policy() = false;
  };
  NodeOptions peer;
  peer.areas = {kArea};
  LinkOptions returning;
  returning.area = kArea;
  returning.first.interfaceName = "to-returning";
  returning.second.addresses = {
      folly::IPAddress::createNetwork("fe80::12/64", -1, /*mask=*/false)};
  LinkOptions healthy;
  healthy.area = kArea;
  healthy.first.interfaceName = kHealthyIf;
  healthy.second.addresses = {
      folly::IPAddress::createNetwork("fe80::22/64", -1, /*mask=*/false)};
  PrefixOptions prefix;
  prefix.area = kArea;
  return TopologyBuilder{"spark-restart-kvstore"}
      .realNode(kDut, dut)
      .syntheticNode(kReturning, peer)
      .syntheticNode(kHealthy, peer)
      .link(kDut, kReturning, returning)
      .link(kDut, kHealthy, healthy)
      .prefix(kReturning, kRetained, prefix)
      .prefix(kHealthy, kControl, prefix)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

template <typename Predicate>
bool
awaitSnapshot(Clock::time_point deadline, Predicate ready) {
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&evb]() noexcept { evb.terminateLoopSoon(); });
  while (Clock::now() < deadline) {
    if (ready()) {
      return true;
    }
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      break;
    }
    if (!timer->scheduleTimeout(std::min(20ms, remaining))) {
      throw std::runtime_error("Unable to schedule KvStore observation");
    }
    evb.loopForever();
  }
  return false;
}

thrift::PeersMap
readPeers(Ctrl& dut) {
  thrift::PeersMap peers;
  dut.sync_getKvStorePeersArea(peers, kArea);
  return peers;
}

bool
isInitialized(const thrift::PeersMap& peers, const char* name) {
  const auto peer = peers.find(name);
  return peer != peers.end() &&
      *peer->second.state() == thrift::KvStorePeerState::INITIALIZED;
}

template <typename Client>
std::optional<thrift::Value>
readLocalPrefix(Client& client, const char* cidr) {
  const auto key = PrefixKey(kDut, folly::IPAddress::createNetwork(cidr), kArea)
                       .getPrefixKeyV2();
  thrift::Publication publication;
  client.sync_getKvStoreKeyValsArea(publication, {key}, kArea);
  const auto it = publication.keyVals()->find(key);
  if (it == publication.keyVals()->end()) {
    return std::nullopt;
  }
  return it->second;
}

void
expectLocalPrefix(const thrift::Value& value, const char* cidr) {
  ASSERT_TRUE(value.value().has_value());
  EXPECT_EQ(kDut, *value.originatorId());
  EXPECT_GT(*value.version(), 0);
  const auto db =
      apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
          *value.value());
  EXPECT_EQ(kDut, *db.thisNodeName());
  EXPECT_FALSE(*db.deletePrefix());
  ASSERT_EQ(1, db.prefixEntries()->size());
  EXPECT_EQ(
      folly::IPAddress::createNetwork(cidr),
      toIPNetwork(*db.prefixEntries()->front().prefix()));
}

bool
matches(
    const std::optional<thrift::Value>& value, const thrift::Value& expected) {
  return value && value->value().has_value() &&
      *value->version() == *expected.version() &&
      *value->originatorId() == *expected.originatorId() &&
      *value->value() == *expected.value();
}

void
publishHealthyMarker(Ctrl& dut, const char* cidr) {
  auto [key, value] = createPrefixKeyValue(
      kHealthy,
      /*version=*/1,
      createPrefixEntry(toIpPrefix(cidr)),
      kArea,
      /*withdraw=*/false);
  thrift::KeySetParams params;
  params.keyVals()->emplace(std::move(key), std::move(value));
  params.nodeIds() = std::vector<std::string>{kHealthy};
  params.senderId() = kHealthy;
  dut.sync_setKvStoreKeyVals(params, kArea);
}

void
expectRetainedThroughMarker(
    OpenrE2eLab& lab, const char* marker, Clock::time_point deadline) {
  const auto network = folly::IPAddress::createNetwork(marker);
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call) {
      break;
    }
    ASSERT_NE("syncFib", call->method)
        << "Full sync can replace retained routes";
    ASSERT_EQ(
        call->prefixes.end(), std::ranges::find(call->prefixes, kRetained))
        << call->method;
    const auto route =
        std::ranges::find_if(call->routes, [&](const auto& entry) {
          return toIPNetwork(*entry.dest()) == network;
        });
    if (route == call->routes.end()) {
      continue;
    }
    EXPECT_EQ("addUnicastRoutes", call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    ASSERT_EQ(1, route->nextHops()->size());
    const auto& address = *route->nextHops()->front().address();
    EXPECT_EQ(kHealthyIf, address.ifName().value_or(""));
    EXPECT_EQ(kHealthyAddress, toString(address));
    return;
  }
  FAIL() << "Missing accepted healthy FibService add for " << marker;
}

TEST(
    SparkRestartKvStoreE2ETest,
    ReturningSessionSyncsNewKeyWithoutFibWithdrawal) {
  OpenrE2eLab lab{makeTopology()};
  lab.start();
  folly::EventBase evb;
  Ctrl dut{connect(evb, lab.controlPort())};
  ASSERT_TRUE(lab.awaitProgrammedRoute(kRetained, {kReturning}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, kTimeout));
  ASSERT_TRUE(awaitSnapshot(Clock::now() + kTimeout, [&] {
    const auto peers = readPeers(dut);
    return isInitialized(peers, kReturning) && isInitialized(peers, kHealthy);
  }));
  const auto originalPort = *readPeers(dut).at(kReturning).ctrlPort();
  ASSERT_GT(originalPort, 0);
  Kv returning{connect(evb, static_cast<std::uint16_t>(originalPort))};
  ASSERT_FALSE(readLocalPrefix(dut, kDuringGrace));
  ASSERT_FALSE(readLocalPrefix(returning, kDuringGrace));

  lab.startFibServiceObservation();
  lab.beginPeerGracefulRestart(kReturning);
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "RESTART", kTimeout));
  const auto graceDeadline = Clock::now() + kGraceWork;
  ASSERT_TRUE(awaitSnapshot(graceDeadline, [&] {
    const auto peers = readPeers(dut);
    return !peers.contains(kReturning) && isInitialized(peers, kHealthy);
  }));

  lab.advertiseLocalPrefix(kDuringGrace);
  std::optional<thrift::Value> graceValue;
  ASSERT_TRUE(awaitSnapshot(graceDeadline, [&] {
    graceValue = readLocalPrefix(dut, kDuringGrace);
    return graceValue && graceValue->value().has_value();
  }));
  ASSERT_NO_FATAL_FAILURE(expectLocalPrefix(*graceValue, kDuringGrace));
  publishHealthyMarker(dut, kGraceMarker);
  ASSERT_NO_FATAL_FAILURE(
      expectRetainedThroughMarker(lab, kGraceMarker, graceDeadline));
  ASSERT_FALSE(readPeers(dut).contains(kReturning));
  ASSERT_FALSE(readLocalPrefix(returning, kDuringGrace));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kRetained, {kReturning}, 0ms));
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "RESTART", 1s));
  ASSERT_LT(Clock::now(), graceDeadline);

  lab.resumePeerSpark(kReturning);
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "ESTABLISHED", kReturnWork));
  ASSERT_TRUE(awaitSnapshot(Clock::now() + kTimeout, [&] {
    const auto peers = readPeers(dut);
    return isInitialized(peers, kReturning) && isInitialized(peers, kHealthy) &&
        *peers.at(kReturning).ctrlPort() == originalPort;
  }));
  ASSERT_TRUE(awaitSnapshot(Clock::now() + kTimeout, [&] {
    return matches(readLocalPrefix(dut, kDuringGrace), *graceValue) &&
        matches(readLocalPrefix(returning, kDuringGrace), *graceValue);
  }));

  ASSERT_FALSE(readLocalPrefix(returning, kLive));
  lab.advertiseLocalPrefix(kLive);
  ASSERT_TRUE(awaitSnapshot(Clock::now() + kTimeout, [&] {
    const auto local = readLocalPrefix(dut, kLive);
    return local && local->value().has_value() &&
        matches(readLocalPrefix(returning, kLive), *local);
  }));
  publishHealthyMarker(dut, kRecoveredMarker);
  ASSERT_NO_FATAL_FAILURE(expectRetainedThroughMarker(
      lab, kRecoveredMarker, Clock::now() + kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kRetained, {kReturning}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, 0ms));
}

} // namespace
} // namespace openr::e2e
