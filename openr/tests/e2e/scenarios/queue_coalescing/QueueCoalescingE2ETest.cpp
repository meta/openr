/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <map>
#include <string>
#include <utility>
#include <vector>

#include <fmt/core.h>
#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Constants.h>
#include <openr/common/LsdbTypes.h>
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
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 20s;
constexpr int kRpcTimeoutMs = 5000;
constexpr char kDut[] = "dut";
constexpr char kPeerA[] = "peer-a";
constexpr char kPeerB[] = "peer-b";
constexpr char kA[] = "A";
constexpr char kB[] = "B";
constexpr char kIfA[] = "to-a";
constexpr char kIfB[] = "to-b";
constexpr char kInitial[] = "2001:db8:9::1/128";
constexpr char kTransient[] = "2001:db8:9::2/128";
constexpr char kFinal[] = "2001:db8:9::3/128";
constexpr char kRouteA[] = "2001:db8:a::/64";
constexpr char kRouteB[] = "2001:db8:b::/64";

LinkOptions
link(
    const char* area, const char* name, const char* dutIp, const char* peerIp) {
  LinkOptions result;
  result.area = area;
  result.first.interfaceName = name;
  result.first.addresses = {
      folly::IPAddress::createNetwork(dutIp, -1, /*mask=*/false)};
  result.second.addresses = {
      folly::IPAddress::createNetwork(peerIp, -1, /*mask=*/false)};
  return result;
}

Topology
makeTopology(std::uint16_t& kvPort) {
  NodeOptions dut;
  dut.areas = {kA, kB};
  dut.customizeConfig = [&kvPort](thrift::OpenrConfig& config) {
    kvPort = static_cast<std::uint16_t>(
        *config.thrift_server()->kvstore_peer_port());
    config.enable_openr_queue_coalescing() = true;
    config.decision_config()->unblock_initial_routes_ms() = 60'000;
    for (auto& area : *config.areas()) {
      area.redistribute_interface_regexes() = {"^to-a$"};
    }
  };
  return TopologyBuilder{"queue-coalescing"}
      .realNode(kDut, dut)
      .syntheticNode(kPeerA, NodeOptions{.areas = {kA}})
      .syntheticNode(kPeerB, NodeOptions{.areas = {kB}})
      .link(kDut, kPeerA, link(kA, kIfA, "fe80::a1/64", "fe80::a2/64"))
      .link(kDut, kPeerB, link(kB, kIfB, "fe80::b1/64", "fe80::b2/64"))
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

std::uint16_t
peerPort(CtrlClient& ctrl, const char* peer, const char* area) {
  thrift::PeersMap peers;
  ctrl.sync_getKvStorePeersArea(peers, area);
  return static_cast<std::uint16_t>(*peers.at(peer).ctrlPort());
}

thrift::PrefixEntry
entry(const std::string& cidr, thrift::PrefixType type) {
  thrift::PrefixEntry result;
  result.prefix() = toIpPrefix(cidr);
  result.type() = type;
  return result;
}

std::string
prefixKey(const thrift::PrefixEntry& prefix, const char* area) {
  return PrefixKey(kDut, toIPNetwork(*prefix.prefix()), area).getPrefixKeyV2();
}

void
expectPeerEntries(
    KvClient& peer,
    const char* area,
    const std::vector<thrift::PrefixEntry>& entries) {
  std::vector<std::string> keys;
  keys.reserve(entries.size());
  for (const auto& prefix : entries) {
    keys.push_back(prefixKey(prefix, area));
  }
  thrift::Publication publication;
  peer.sync_getKvStoreKeyValsArea(publication, keys, area);
  EXPECT_EQ(area, *publication.area());
  ASSERT_EQ(keys.size(), publication.keyVals()->size());
  for (std::size_t i = 0; i < keys.size(); ++i) {
    SCOPED_TRACE(keys[i]);
    const auto& value = publication.keyVals()->at(keys[i]);
    EXPECT_EQ(kDut, *value.originatorId());
    ASSERT_TRUE(value.value().has_value());
    const auto db =
        apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
            *value.value());
    EXPECT_EQ(kDut, *db.thisNodeName());
    EXPECT_FALSE(*db.deletePrefix());
    EXPECT_EQ(std::vector{entries[i]}, *db.prefixEntries());
  }
}

void
expectExactFibAdds(OpenrE2eLab& lab) {
  std::map<std::string, std::pair<std::string, std::string>> expected{
      {kRouteA, {kIfA, "fe80::a2"}}, {kRouteB, {kIfB, "fe80::b2"}}};
  const auto deadline = Clock::now() + kTimeout;
  while (!expected.empty() && Clock::now() < deadline) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now()));
    ASSERT_TRUE(call) << "No accepted adds for " << expected.size()
                      << " routes";
    EXPECT_EQ(
        static_cast<std::int16_t>(thrift::FibClient::OPENR), call->clientId);
    ASSERT_TRUE(call->accepted);
    for (const auto& route : call->routes) {
      const auto cidr =
          folly::IPAddress::networkToString(toIPNetwork(*route.dest()));
      const auto found = expected.find(cidr);
      if (found == expected.end()) {
        continue;
      }
      EXPECT_EQ("addUnicastRoutes", call->method);
      ASSERT_EQ(1, route.nextHops()->size());
      const auto& address = *route.nextHops()->front().address();
      EXPECT_EQ(found->second.first, address.ifName().value_or(""));
      EXPECT_EQ(found->second.second, toIPAddress(address).str());
      expected.erase(found);
    }
  }
  EXPECT_TRUE(expected.empty());
}

void
sendPeerBurst(KvClient& wire) {
  thrift::KeySetParams params;
  params.senderId() = kPeerA;
  for (int i = 0; i < 8192; ++i) {
    thrift::Value value;
    value.originatorId() = kPeerA;
    value.ttl() = Constants::kTtlInfinity;
    value.value() = std::string(256, 'x');
    params.keyVals()->emplace(
        fmt::format("queue-noise:{}", i), std::move(value));
  }
  for (int version = 1; version <= 4; ++version) {
    for (auto& [_, value] : *params.keyVals()) {
      value.version() = version;
    }
    thrift::SetKeyValsResult response;
    wire.sync_setKvStoreKeyValues(response, params, kA);
    ASSERT_TRUE(response.noMergeReasons()->empty());
  }
}

TEST(QueueCoalescingE2ETest, ConvergesAfterAddressFlapsAndTwoAreaBurst) {
  std::uint16_t kvPort = 0;
  OpenrE2eLab lab{makeTopology(kvPort)};
  lab.startFibServiceObservation();
  lab.start();
  const auto startup = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(startup);
  EXPECT_EQ("syncFib", startup->method);
  ASSERT_TRUE(startup->accepted);
  ASSERT_TRUE(lab.awaitAdjacency(kPeerA, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kPeerB, /*isUp=*/true, kTimeout));

  folly::EventBase evb;
  CtrlClient ctrl{connect(evb, lab.controlPort())};
  std::map<thrift::InitializationEvent, std::int64_t> events;
  ctrl.sync_getInitializationEvents(events);
  EXPECT_TRUE(events.contains(thrift::InitializationEvent::KVSTORE_SYNCED));
  std::map<std::string, std::int64_t> counters;
  ctrl.sync_getCounters(counters);
  EXPECT_TRUE(
      counters.contains("initialization.ADJACENCY_DB_SYNCED.duration_ms"));
  KvClient peerA{connect(evb, peerPort(ctrl, kPeerA, kA))};
  KvClient peerB{connect(evb, peerPort(ctrl, kPeerB, kB))};
  KvClient wire{connect(evb, kvPort)};

  lab.setInterfaceAddress(kPeerA, kInitial, /*isPresent=*/true);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeerB, kInitial, /*isAdvertised=*/true, kTimeout));
  lab.setInterfaceAddress(kPeerA, kInitial, /*isPresent=*/false);
  lab.setInterfaceAddress(kPeerA, kTransient, /*isPresent=*/true);
  lab.setInterfaceAddress(kPeerA, kTransient, /*isPresent=*/false);
  lab.setInterfaceAddress(kPeerA, kFinal, /*isPresent=*/true);

  std::vector<thrift::PrefixEntry> burst;
  for (int i = 1; i <= 512; ++i) {
    auto prefix = entry(
        fmt::format("2001:db8:beef:{:x}::/64", i), thrift::PrefixType::DEFAULT);
    prefix.tags() = {"queue-burst"};
    burst.push_back(std::move(prefix));
  }
  ctrl.sync_advertisePrefixes(burst);
  ASSERT_NO_FATAL_FAILURE(sendPeerBurst(wire));
  lab.advertisePrefix(kPeerA, kRouteA, PrefixOptions{.area = kA});
  lab.advertisePrefix(kPeerB, kRouteB, PrefixOptions{.area = kB});
  expectExactFibAdds(lab);
  EXPECT_TRUE(
      lab.awaitPeerPrefix(kPeerB, kRouteA, /*isAdvertised=*/true, kTimeout));
  EXPECT_TRUE(
      lab.awaitPeerPrefix(kPeerA, kRouteB, /*isAdvertised=*/true, kTimeout));
  EXPECT_TRUE(
      lab.awaitPeerPrefix(kPeerB, kInitial, /*isAdvertised=*/false, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeerA, kFinal, /*isAdvertised=*/true, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeerB, kFinal, /*isAdvertised=*/true, kTimeout));
  const auto deadline = Clock::now() + kTimeout;
  for (const auto& prefix : burst) {
    const auto cidr =
        folly::IPAddress::networkToString(toIPNetwork(*prefix.prefix()));
    for (const auto* peer : {kPeerA, kPeerB}) {
      ASSERT_LT(Clock::now(), deadline) << peer << ": " << cidr;
      ASSERT_TRUE(lab.awaitPeerPrefix(
          peer,
          cidr,
          /*isAdvertised=*/true,
          std::chrono::ceil<std::chrono::milliseconds>(
              deadline - Clock::now())))
          << peer << ": " << cidr;
    }
  }
  expectPeerEntries(peerA, kA, burst);
  expectPeerEntries(peerB, kB, burst);

  auto loopback = entry(kFinal, thrift::PrefixType::LOOPBACK);
  loopback.tags() = {"INTERFACE_SUBNET", "dut:to-a"};
  loopback.metrics()->path_preference() = 1000;
  loopback.metrics()->source_preference() = 200;
  expectPeerEntries(peerA, kA, {loopback});
  expectPeerEntries(peerB, kB, {loopback});
  auto fromA = entry(kRouteA, thrift::PrefixType::RIB);
  fromA.area_stack() = {kA};
  fromA.metrics()->distance() = 1;
  auto fromB = entry(kRouteB, thrift::PrefixType::RIB);
  fromB.area_stack() = {kB};
  fromB.metrics()->distance() = 1;
  expectPeerEntries(peerA, kA, {fromB});
  expectPeerEntries(peerB, kB, {fromA});
  EXPECT_TRUE(lab.awaitProgrammedRoute(kRouteA, {kPeerA}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kRouteB, {kPeerB}, 0ms));
}

} // namespace
} // namespace openr::e2e
