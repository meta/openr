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
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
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
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = 20s;
constexpr auto kRpcTimeoutMs = 5000;
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kOrigin[] = "origin";
constexpr char kObserver[] = "observer";
constexpr char kAreaA[] = "A";
constexpr char kAreaB[] = "B";
constexpr char kSourceIf[] = "to-origin";
constexpr char kSourceV6[] = "fe80::a2";
constexpr char kAggregate[] = "2001:db8:100::/48";
constexpr char kWitness[] = "2001:db8:100:1::/64";
constexpr char kSupport[] = "2001:db8:100:1::1/128";
constexpr char kMarker[] = "2001:db8:200::/64";
constexpr char kAggregateTag[] = "gated-aggregate";
constexpr char kWitnessTag[] = "support-withdrawal-witness";
constexpr char kMarkerTag[] = "post-recovery-marker";
constexpr char kAdd[] = "addUnicastRoutes";
constexpr char kDelete[] = "deleteUnicastRoutes";
constexpr char kSync[] = "syncFib";

thrift::OriginatedPrefix
aggregate(const char* prefix, const char* tag, bool install) {
  thrift::OriginatedPrefix result;
  result.prefix() = prefix;
  result.tags() = {tag};
  result.minimum_supporting_routes() = 1;
  result.install_to_fib() = install;
  return result;
}

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kAreaA, kAreaB};
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.originated_prefixes() = std::vector{
        aggregate(kAggregate, kAggregateTag, /*install=*/true),
        aggregate(kWitness, kWitnessTag, /*install=*/false)};
  };
  NodeOptions origin;
  origin.areas = {kAreaA};
  NodeOptions observer;
  observer.areas = {kAreaB};
  LinkOptions sourceLink;
  sourceLink.area = kAreaA;
  sourceLink.first.interfaceName = kSourceIf;
  sourceLink.first.addresses = {
      folly::IPAddress::createNetwork("fe80::a1/64", -1, /*mask=*/false)};
  sourceLink.second.addresses = {
      folly::IPAddress::createNetwork("fe80::a2/64", -1, /*mask=*/false)};
  LinkOptions observerLink;
  observerLink.area = kAreaB;
  return TopologyBuilder{"fib-aggregate-retry-scope"}
      .realNode(kDut, dut)
      .syntheticNode(kOrigin, origin)
      .syntheticNode(kObserver, observer)
      .link(kDut, kOrigin, sourceLink)
      .link(kDut, kObserver, observerLink)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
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
configuredEntry(const char* prefix, const char* tag) {
  thrift::PrefixEntry result;
  result.prefix() = toIpPrefix(prefix);
  result.type() = thrift::PrefixType::CONFIG;
  result.tags() = {tag};
  return result;
}

class PeerReceiver final {
 public:
  PeerReceiver(const char* name, const char* area, CtrlClient& ctrl)
      : name_{name},
        area_{area},
        client_{connect(evb_, peerPort(ctrl, name, area))} {}

  std::int64_t
  expectChange(
      OpenrE2eLab& lab,
      const char* prefix,
      const thrift::PrefixEntry& expected,
      bool withdrawn = false,
      std::int64_t previous = 0) {
    SCOPED_TRACE(testing::Message() << name_ << ": " << prefix);
    if (!lab.awaitPeerPrefix(name_, prefix, !withdrawn, kTimeout)) {
      throw std::runtime_error(std::string{name_} + " missed " + prefix);
    }
    const auto value = read(prefix);
    if (!value || !value->value()) {
      throw std::runtime_error(
          std::string{name_} + " has no payload for " + prefix);
    }
    EXPECT_EQ(kDut, *value->originatorId());
    EXPECT_GT(*value->version(), previous);
    const auto db =
        apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
            *value->value());
    EXPECT_EQ(kDut, *db.thisNodeName());
    EXPECT_EQ(withdrawn, *db.deletePrefix());
    EXPECT_EQ(std::vector{expected}, *db.prefixEntries());
    return *value->version();
  }

  void
  expectMissing(const char* prefix) {
    EXPECT_FALSE(read(prefix)) << name_ << ": " << prefix;
  }

 private:
  std::optional<thrift::Value>
  read(const char* prefix) {
    const auto key =
        PrefixKey(kDut, folly::IPAddress::createNetwork(prefix), area_)
            .getPrefixKeyV2();
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(publication, {key}, area_);
    EXPECT_EQ(area_, *publication.area());
    const auto found = publication.keyVals()->find(key);
    return found == publication.keyVals()->end()
        ? std::nullopt
        : std::optional<thrift::Value>{found->second};
  }

  const char* name_;
  const char* area_;
  folly::EventBase evb_;
  KvClient client_;
};

bool
contains(const std::vector<std::string>& prefixes, std::string_view prefix) {
  return std::ranges::find(prefixes, prefix) != prefixes.end();
}

std::optional<FibCall>
nextWrite(
    OpenrE2eLab& lab,
    std::string_view method,
    std::string_view prefix,
    bool forbidAggregateAdd = false) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call) {
      break;
    }
    if (forbidAggregateAdd && call->method != kDelete) {
      EXPECT_FALSE(contains(call->prefixes, kAggregate))
          << "Stale aggregate request before the recovery marker";
    }
    if (call->method == method && contains(call->prefixes, prefix)) {
      return call;
    }
  }
  return std::nullopt;
}

void
expectWrite(const FibCall& call, const char* prefix, bool accepted) {
  EXPECT_EQ(kFibClient, call.clientId);
  EXPECT_EQ(std::vector<std::string>{prefix}, call.prefixes);
  EXPECT_EQ(accepted, call.accepted);
  EXPECT_EQ(
      accepted ? std::vector<std::string>{prefix} : std::vector<std::string>{},
      call.acceptedPrefixes);
  EXPECT_EQ(
      accepted ? std::vector<std::string>{} : std::vector<std::string>{prefix},
      call.failedAddPrefixes);
  EXPECT_TRUE(call.failedDeletePrefixes.empty());
}

void
expectDrop(const FibCall& call, bool accepted) {
  expectWrite(call, kAggregate, accepted);
  ASSERT_EQ(1, call.routes.size());
  EXPECT_EQ(toIpPrefix(kAggregate), *call.routes.front().dest());
  EXPECT_TRUE(call.routes.front().nextHops()->empty());
}

void
expectViaOrigin(const FibCall& call, const char* prefix) {
  expectWrite(call, prefix, /*accepted=*/true);
  ASSERT_EQ(1, call.routes.size());
  const auto& route = call.routes.front();
  EXPECT_EQ(toIpPrefix(prefix), *route.dest());
  ASSERT_EQ(1, route.nextHops()->size());
  const auto& hop = route.nextHops()->front();
  EXPECT_EQ(kSourceIf, hop.address()->ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{kSourceV6}, toIPAddress(*hop.address()));
  EXPECT_EQ(kAreaA, hop.area().value_or(""));
  EXPECT_EQ(kOrigin, hop.neighborNodeName().value_or(""));
}

TEST(FibAggregateRetryScopeE2ETest, WithdrawSupportBeforeAcceptingRetry) {
  OpenrE2eLab lab{makeTopology()};
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kOrigin, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kObserver, /*isUp=*/true, kTimeout));

  /* Drain the configured warm-start drop before introducing dynamic support. */
  const auto startup = nextWrite(lab, kSync, kAggregate);
  ASSERT_TRUE(startup);
  ASSERT_NO_FATAL_FAILURE(expectDrop(*startup, /*accepted=*/true));
  const auto cleanup = nextWrite(lab, kDelete, kAggregate);
  ASSERT_TRUE(cleanup);
  expectWrite(*cleanup, kAggregate, /*accepted=*/true);
  ASSERT_TRUE(lab.awaitRouteAbsent(kAggregate, 0ms));

  folly::EventBase evb;
  CtrlClient ctrl{connect(evb, lab.controlPort())};
  PeerReceiver origin{kOrigin, kAreaA, ctrl};
  PeerReceiver observer{kObserver, kAreaB, ctrl};
  origin.expectMissing(kAggregate);
  observer.expectMissing(kAggregate);

  lab.setFibServiceRejectedPrefixes({kAggregate});
  lab.advertisePrefix(kOrigin, kSupport);
  const auto support = nextWrite(lab, kAdd, kSupport);
  ASSERT_TRUE(support);
  ASSERT_NO_FATAL_FAILURE(expectViaOrigin(*support, kSupport));
  const auto rejected = nextWrite(lab, kAdd, kAggregate);
  ASSERT_TRUE(rejected);
  ASSERT_NO_FATAL_FAILURE(expectDrop(*rejected, /*accepted=*/false));
  const auto witness = configuredEntry(kWitness, kWitnessTag);
  const auto witnessVersion = observer.expectChange(lab, kWitness, witness);
  observer.expectMissing(kAggregate);

  lab.withdrawPrefix(kOrigin, kSupport);
  const auto withdrawn = nextWrite(lab, kDelete, kSupport);
  ASSERT_TRUE(withdrawn);
  expectWrite(*withdrawn, kSupport, /*accepted=*/true);
  thrift::PrefixEntry tombstone;
  tombstone.prefix() = toIpPrefix(kWitness);
  const auto withdrawnVersion = observer.expectChange(
      lab, kWitness, tombstone, /*withdrawn=*/true, witnessVersion);
  const auto canceled = nextWrite(lab, kDelete, kAggregate);
  ASSERT_TRUE(canceled) << "PrefixManager did not retract the desired drop";
  expectWrite(*canceled, kAggregate, /*accepted=*/true);
  ASSERT_TRUE(lab.awaitRouteAbsent(kSupport, 0ms));
  ASSERT_TRUE(lab.awaitRouteAbsent(kAggregate, 0ms));

  lab.startFibServiceObservation();
  lab.setFibServiceRejectedPrefixes({});
  PrefixOptions markerOptions;
  markerOptions.tags = {kMarkerTag};
  lab.advertisePrefix(kOrigin, kMarker, std::move(markerOptions));
  const auto marker =
      nextWrite(lab, kAdd, kMarker, /*forbidAggregateAdd=*/true);
  ASSERT_TRUE(marker);
  ASSERT_NO_FATAL_FAILURE(expectViaOrigin(*marker, kMarker));
  auto markerEntry = configuredEntry(kMarker, kMarkerTag);
  markerEntry.type() = thrift::PrefixType::RIB;
  markerEntry.area_stack() = {kAreaA};
  markerEntry.metrics()->distance() = 1;
  observer.expectChange(lab, kMarker, markerEntry);
  origin.expectMissing(kMarker);
  origin.expectMissing(kAggregate);
  observer.expectMissing(kAggregate);
  ASSERT_TRUE(lab.awaitRouteAbsent(kAggregate, 0ms));

  lab.advertisePrefix(kOrigin, kSupport);
  const auto freshSupport = nextWrite(lab, kAdd, kSupport);
  ASSERT_TRUE(freshSupport);
  ASSERT_NO_FATAL_FAILURE(expectViaOrigin(*freshSupport, kSupport));
  const auto freshDrop = nextWrite(lab, kAdd, kAggregate);
  ASSERT_TRUE(freshDrop);
  ASSERT_NO_FATAL_FAILURE(expectDrop(*freshDrop, /*accepted=*/true));
  const auto installed = configuredEntry(kAggregate, kAggregateTag);
  origin.expectChange(lab, kAggregate, installed);
  observer.expectChange(lab, kAggregate, installed);
  observer.expectChange(
      lab, kWitness, witness, /*withdrawn=*/false, withdrawnVersion);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kAggregate, {}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kSupport, {kOrigin}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kOrigin}, 0ms));
}

} // namespace
} // namespace openr::e2e
