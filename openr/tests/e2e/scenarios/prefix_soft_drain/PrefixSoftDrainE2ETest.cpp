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
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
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
constexpr auto kRpcTimeout = 5000ms;
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kIngress[] = "ingress";
constexpr char kEgress[] = "egress";
constexpr char kReceiver[] = "receiver";
constexpr char kPrefix[] = "2001:db8:401::/64";
constexpr std::int32_t kSoftDrain = 20;
constexpr std::int32_t kAdvertisedDistance = 8;
constexpr std::int32_t kSourcePreference = 100;

struct Origin {
  const char* name;
  const char* interface;
  const char* localAddress;
  const char* remoteAddress;
  const char* hop;
  const char* tag;
  std::int32_t preference;
};

constexpr Origin kA{
    "alpha", "to-alpha", "fe80::a1/64", "fe80::a2/64", "fe80::a2", "a", 200};
constexpr Origin kB{
    "beta", "to-beta", "fe80::b1/64", "fe80::b2/64", "fe80::b2", "b", 100};

Topology
makeTopology(std::uint16_t& kvPort) {
  NodeOptions dut;
  dut.areas = {kIngress, kEgress};
  dut.customizeConfig = [&kvPort](thrift::OpenrConfig& config) {
    config.enable_best_route_selection() = true;
    kvPort = *config.thrift_server()->kvstore_peer_port();
  };
  NodeOptions ingress;
  ingress.areas = {kIngress};
  NodeOptions egress;
  egress.areas = {kEgress};
  LinkOptions egressLink;
  egressLink.area = kEgress;
  TopologyBuilder topology{"prefix-soft-drain"};
  topology.realNode(kDut, dut)
      .syntheticNode(kReceiver, egress)
      .link(kDut, kReceiver, egressLink);
  for (const auto* origin : {&kA, &kB}) {
    LinkOptions link;
    link.area = kIngress;
    link.first.interfaceName = origin->interface;
    link.first.addresses = {folly::IPAddress::createNetwork(
        origin->localAddress, -1, /*mask=*/false)};
    link.second.addresses = {folly::IPAddress::createNetwork(
        origin->remoteAddress, -1, /*mask=*/false)};
    topology.syntheticNode(origin->name, ingress)
        .link(kDut, origin->name, link);
  }
  return topology.build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto socket =
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeout.count());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeout.count());
  return channel;
}

std::uint16_t
receiverPort(CtrlClient& ctrl) {
  thrift::PeersMap peers;
  ctrl.sync_getKvStorePeersArea(peers, kEgress);
  return static_cast<std::uint16_t>(*peers.at(kReceiver).ctrlPort());
}

std::string
prefixKey(const char* node, const char* area) {
  return PrefixKey(node, folly::IPAddress::createNetwork(kPrefix), area)
      .getPrefixKeyV2();
}

std::optional<thrift::Value>
readKey(
    KvClient& client,
    const std::string& key,
    const char* area,
    std::chrono::milliseconds timeout = kRpcTimeout) {
  thrift::Publication publication;
  apache::thrift::RpcOptions options;
  options.setTimeout(timeout);
  client.sync_getKvStoreKeyValsArea(options, publication, {key}, area);
  EXPECT_EQ(area, *publication.area());
  const auto found = publication.keyVals()->find(key);
  return found == publication.keyVals()->end()
      ? std::nullopt
      : std::optional<thrift::Value>{found->second};
}

void
publishDrain(KvClient& client, const Origin& origin, std::int32_t increment) {
  const auto key = std::string{"adj:"} + origin.name;
  const auto before = readKey(client, key, kIngress);
  ASSERT_TRUE(before && before->value().has_value());
  ASSERT_EQ(origin.name, *before->originatorId());
  apache::thrift::CompactSerializer serializer;
  auto database =
      readThriftObjStr<thrift::AdjacencyDatabase>(*before->value(), serializer);
  ASSERT_EQ(origin.name, *database.thisNodeName());
  ASSERT_FALSE(*database.isOverloaded());
  ASSERT_EQ(1, database.adjacencies()->size());
  ASSERT_EQ(kDut, *database.adjacencies()->front().otherNodeName());
  ASSERT_EQ(origin.interface, *database.adjacencies()->front().otherIfName());
  ASSERT_NE(increment, *database.nodeMetricIncrementVal());

  database.nodeMetricIncrementVal() = increment;
  const auto version = *before->version() + 1;
  const auto payload = writeThriftObjStr(database, serializer);
  thrift::KeySetParams params;
  params.keyVals()->emplace(
      key, createThriftValue(version, origin.name, payload));
  params.senderId() = origin.name;
  params.nodeIds() = {origin.name};
  client.sync_setKvStoreKeyVals(params, kIngress);
  const auto after = readKey(client, key, kIngress);
  ASSERT_TRUE(after && after->value().has_value());
  EXPECT_EQ(version, *after->version());
  EXPECT_EQ(payload, *after->value());
}

void
advertise(OpenrE2eLab& lab, const Origin& origin) {
  PrefixOptions options;
  options.area = kIngress;
  options.tags = {origin.tag};
  auto& metrics = options.attributes.metrics.emplace();
  metrics.path_preference() = origin.preference;
  metrics.source_preference() = kSourcePreference;
  metrics.distance() = kAdvertisedDistance;
  lab.advertisePrefix(origin.name, kPrefix, std::move(options));
}

void
expectFib(OpenrE2eLab& lab, const Origin& expected) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(call) << "FibService did not install via " << expected.name;
    if (std::ranges::find(call->prefixes, std::string_view{kPrefix}) ==
        call->prefixes.end()) {
      continue;
    }
    ASSERT_EQ(kFibClient, call->clientId);
    ASSERT_EQ("addUnicastRoutes", call->method);
    ASSERT_TRUE(call->accepted);
    ASSERT_EQ(std::vector<std::string>{kPrefix}, call->acceptedPrefixes);
    ASSERT_EQ(1, call->routes.size());
    const auto& route = call->routes.front();
    ASSERT_EQ(toIpPrefix(kPrefix), *route.dest());
    ASSERT_EQ(1, route.nextHops()->size());
    const auto& hop = route.nextHops()->front();
    EXPECT_EQ(expected.interface, hop.address()->ifName().value_or(""));
    EXPECT_EQ(folly::IPAddress{expected.hop}, toIPAddress(*hop.address()));
    EXPECT_EQ(expected.name, hop.neighborNodeName().value_or(""));
    EXPECT_EQ(kIngress, hop.area().value_or(""));
    EXPECT_EQ(1, *hop.metric());
    EXPECT_EQ(1, *hop.cost());
    EXPECT_EQ(0, *hop.weight());
    EXPECT_TRUE(lab.awaitProgrammedRoute(kPrefix, {expected.name}, 0ms));
    return;
  }
  FAIL() << "FibService did not install via " << expected.name;
}

std::int64_t
expectRib(
    KvClient& receiver,
    std::int64_t previousVersion,
    const Origin& origin,
    std::int32_t drain) {
  const auto key = prefixKey(kDut, kEgress);
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
    const auto value =
        readKey(receiver, key, kEgress, std::min(remaining, kRpcTimeout));
    if (!value || *value->version() <= previousVersion) {
      continue;
    }
    if (!value->value().has_value()) {
      throw std::runtime_error("Egress RIB key has no payload");
    }
    EXPECT_EQ(kDut, *value->originatorId());
    const auto db =
        apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
            *value->value());
    thrift::PrefixEntry expected;
    expected.prefix() = toIpPrefix(kPrefix);
    expected.type() = thrift::PrefixType::RIB;
    expected.tags() = {origin.tag};
    expected.area_stack() = {kIngress};
    expected.metrics()->path_preference() = origin.preference;
    expected.metrics()->source_preference() = kSourcePreference;
    expected.metrics()->distance() = kAdvertisedDistance + 1;
    expected.metrics()->drain_metric() = drain;
    EXPECT_EQ(kDut, *db.thisNodeName());
    EXPECT_FALSE(*db.deletePrefix());
    EXPECT_EQ(std::vector{expected}, *db.prefixEntries());
    return *value->version();
  }
  throw std::runtime_error(
      std::string{"Egress missed newer RIB from "} + origin.name);
}

TEST(
    PrefixSoftDrainE2ETest, RedistributesDrainOnlyWhenSelectedOriginIsDrained) {
  std::uint16_t kvPort{0};
  OpenrE2eLab lab{makeTopology(kvPort)};
  lab.startFibServiceObservation();
  lab.start();
  const auto initial = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(initial);
  ASSERT_EQ("syncFib", initial->method);
  ASSERT_TRUE(initial->accepted);
  for (const auto* peer : {kA.name, kB.name, kReceiver}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer, /*isUp=*/true, kTimeout));
  }
  ASSERT_NE(0, kvPort);
  folly::EventBase evb;
  KvClient ingress{connect(evb, kvPort)};
  CtrlClient ctrl{connect(evb, lab.controlPort())};

  advertise(lab, kB);
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kB));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kReceiver, kPrefix, /*isAdvertised=*/true, kTimeout));
  KvClient receiver{connect(evb, receiverPort(ctrl))};
  auto version = expectRib(receiver, 0, kB, /*drain=*/0);
  advertise(lab, kA);
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kA));
  version = expectRib(receiver, version, kA, /*drain=*/0);
  const auto aPrefix = readKey(ingress, prefixKey(kA.name, kIngress), kIngress);
  const auto bPrefix = readKey(ingress, prefixKey(kB.name, kIngress), kIngress);
  ASSERT_TRUE(aPrefix && aPrefix->value().has_value());
  ASSERT_TRUE(bPrefix && bPrefix->value().has_value());

  ASSERT_NO_FATAL_FAILURE(publishDrain(ingress, kA, kSoftDrain));
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kB));
  version = expectRib(receiver, version, kB, /*drain=*/0);

  ASSERT_NO_FATAL_FAILURE(publishDrain(ingress, kB, kSoftDrain));
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kA));
  version = expectRib(receiver, version, kA, /*drain=*/1);

  ASSERT_NO_FATAL_FAILURE(publishDrain(ingress, kB, 0));
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kB));
  expectRib(receiver, version, kB, /*drain=*/0);

  const auto finalA = readKey(ingress, prefixKey(kA.name, kIngress), kIngress);
  const auto finalB = readKey(ingress, prefixKey(kB.name, kIngress), kIngress);
  ASSERT_TRUE(finalA && finalA->value().has_value());
  ASSERT_TRUE(finalB && finalB->value().has_value());
  EXPECT_EQ(*aPrefix->version(), *finalA->version());
  EXPECT_EQ(*bPrefix->version(), *finalB->version());
  EXPECT_EQ(*aPrefix->value(), *finalA->value());
  EXPECT_EQ(*bPrefix->value(), *finalB->value());
}

} // namespace
} // namespace openr::e2e
