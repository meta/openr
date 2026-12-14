/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using Clock = std::chrono::steady_clock;
constexpr auto kTimeout = std::chrono::seconds{20};
constexpr auto kSnapshot = std::chrono::milliseconds::zero();
constexpr auto kHoldTime = std::chrono::seconds{15};
constexpr std::uint32_t kRpcTimeoutMs{1000};
constexpr char kArea[] = "0";
constexpr char kDut[] = "dut";
constexpr char kHealthy[] = "healthy";
constexpr char kLate[] = "late";
constexpr char kBehind[] = "behind";
constexpr char kLateLink[] = "late-link";
constexpr char kDutIf[] = "dut-late";
constexpr char kLateIf[] = "late-dut";
constexpr char kLateAddress[] = "fe80::42";
constexpr char kHealthyPrefix[] = "2001:db8:41::/64";
constexpr char kLatePrefix[] = "2001:db8:42::/64";
constexpr char kBehindPrefix[] = "2001:db8:43::/64";

Topology
makeTopology(std::uint16_t& kvStorePort) {
  NodeOptions dut;
  dut.customizeConfig = [&kvStorePort](thrift::OpenrConfig& config) {
    kvStorePort = config.thrift_server()->kvstore_peer_port().value();
    // SparkFaker sends every 10s. Retain the link beyond the negotiated hold
    // timer to prove Spark received a heartbeat while the hold bit was set.
    config.spark_config()->hold_time_s() = kHoldTime.count();
  };
  LinkOptions options;
  options.name = kLateLink;
  options.first.interfaceName = kDutIf;
  options.second.interfaceName = kLateIf;
  options.second.addresses = {folly::IPAddress::createNetwork(
      std::string{kLateAddress} + "/64", -1, /*mask=*/false)};
  auto lateLink = makeLink(kDut, kLate, /*ordinal=*/0, options);
  lateLink.operational = false;
  return TopologyBuilder{"spark-adjacency-hold"}
      .realNode(kDut, dut)
      .syntheticNode(kHealthy)
      .syntheticNode(kLate)
      .syntheticNode(kBehind)
      .link(kDut, kHealthy)
      .link(std::move(lateLink))
      .link(kLate, kBehind)
      .prefix(kHealthy, kHealthyPrefix)
      .prefix(kLate, kLatePrefix)
      .prefix(kBehind, kBehindPrefix)
      .build();
}

// Pace snapshot RPCs with the event loop, stopping on the first matching value.
bool
awaitSnapshot(const std::function<bool()>& ready) {
  const auto deadline = Clock::now() + kTimeout;
  folly::EventBase timer;
  auto tick = folly::AsyncTimeout::make(
      timer, [&]() noexcept { timer.terminateLoopSoon(); });
  while (!ready()) {
    if (Clock::now() >= deadline || !tick->scheduleTimeout(20)) {
      return false;
    }
    timer.loopForever();
  }
  return true;
}

struct PublishedAdjacency {
  std::int64_t version;
  thrift::AdjacencyDatabase database;
};

class WireObserver {
 public:
  WireObserver(std::uint16_t ctrlPort, std::uint16_t kvPort)
      : ctrl_(connect(ctrlPort)), kv_(connect(kvPort)) {}

  bool
  initialized() {
    using Event = thrift::InitializationEvent;
    std::map<Event, std::int64_t> events;
    ctrl_.sync_getInitializationEvents(events);
    return events.contains(Event::NEIGHBOR_DISCOVERED) &&
        events.contains(Event::INITIALIZED) &&
        events.at(Event::INITIALIZED) >= events.at(Event::NEIGHBOR_DISCOVERED);
  }

  std::optional<PublishedAdjacency>
  readAdjacency(const char* node) {
    const auto value = readKey(std::string{"adj:"} + node);
    if (!value || !value->value()) {
      return std::nullopt;
    }
    auto database = readThriftObjStr<thrift::AdjacencyDatabase>(
        *value->value(), serializer_);
    return PublishedAdjacency{*value->version(), std::move(database)};
  }

  bool
  hasPrefix(const char* node, const char* prefix) {
    const auto value =
        readKey(PrefixKey(node, folly::IPAddress::createNetwork(prefix), kArea)
                    .getPrefixKeyV2());
    return value && value->value() &&
        !*readThriftObjStr<thrift::PrefixDatabase>(*value->value(), serializer_)
              .deletePrefix();
  }

  bool
  computedPair(bool dutHolds, bool lateHolds) {
    thrift::AdjacenciesFilter filter;
    filter.selectAreas().ensure().insert(kArea);
    std::map<std::string, std::vector<thrift::AdjacencyDatabase>> areas;
    ctrl_.sync_getDecisionAreaAdjacenciesComputed(
        areas, filter, /*p_bidir=*/true);
    bool dut = false;
    bool late = false;
    for (const auto& database : areas[kArea]) {
      if (*database.thisNodeName() == kDut) {
        dut = hasAdjacency(database, kLate, kDutIf, kLateIf, dutHolds);
      } else if (*database.thisNodeName() == kLate) {
        late = hasAdjacency(database, kDut, kLateIf, kDutIf, lateHolds);
      }
    }
    return dut && late;
  }

  void
  publishReverseHold(PublishedAdjacency publication) {
    for (auto& adj : *publication.database.adjacencies()) {
      if (*adj.otherNodeName() == kDut && *adj.ifName() == kLateIf) {
        adj.adjOnlyUsedByOtherNode() = true;
      }
    }
    thrift::KeySetParams params;
    params.keyVals()->emplace(
        std::string{"adj:"} + kLate,
        createThriftValue(
            publication.version + 1,
            kLate,
            writeThriftObjStr(publication.database, serializer_)));
    params.senderId() = kLate;
    params.nodeIds() = {kLate};
    kv_.sync_setKvStoreKeyVals(params, kArea);
  }

  static bool
  hasAdjacency(
      const thrift::AdjacencyDatabase& database,
      const char* peer,
      const char* localIf,
      const char* remoteIf,
      bool hold) {
    return std::any_of(
        database.adjacencies()->begin(),
        database.adjacencies()->end(),
        [&](const auto& adj) {
          return *adj.otherNodeName() == peer && *adj.ifName() == localIf &&
              *adj.otherIfName() == remoteIf &&
              *adj.adjOnlyUsedByOtherNode() == hold;
        });
  }

 private:
  apache::thrift::RocketClientChannel::Ptr
  connect(std::uint16_t port) {
    auto channel = apache::thrift::RocketClientChannel::newChannel(
        folly::AsyncSocket::newSocket(&eventBase_, "::1", port, kRpcTimeoutMs));
    channel->setTimeout(kRpcTimeoutMs);
    return channel;
  }

  std::optional<thrift::Value>
  readKey(const std::string& key) {
    thrift::Publication publication;
    kv_.sync_getKvStoreKeyValsArea(publication, {key}, kArea);
    const auto value = publication.keyVals()->find(key);
    return value == publication.keyVals()->end()
        ? std::nullopt
        : std::optional<thrift::Value>{std::move(value->second)};
  }

  folly::EventBase eventBase_;
  apache::thrift::Client<thrift::OpenrCtrl> ctrl_;
  apache::thrift::Client<thrift::KvStoreService> kv_;
  apache::thrift::CompactSerializer serializer_;
};

void
expectNoLateWrites(OpenrE2eLab& lab) {
  const auto deadline = Clock::now() + kHoldTime + std::chrono::seconds{2};
  while (Clock::now() < deadline) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    const auto call = lab.awaitFibServiceCall(std::max(remaining, kSnapshot));
    if (!call) {
      return;
    }
    for (const auto& prefix : call->prefixes) {
      EXPECT_NE(kLatePrefix, prefix) << call->method;
      EXPECT_NE(kBehindPrefix, prefix) << call->method;
      if (call->method == "deleteUnicastRoutes") {
        EXPECT_NE(kHealthyPrefix, prefix);
      }
    }
  }
}

void
expectLateWrites(OpenrE2eLab& lab) {
  auto late = toIpPrefix(kLatePrefix);
  auto behind = toIpPrefix(kBehindPrefix);
  bool seenLate = false;
  bool seenBehind = false;
  const auto deadline = Clock::now() + kTimeout;
  while (!seenLate || !seenBehind) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    ASSERT_GT(remaining, kSnapshot);
    const auto call = lab.awaitFibServiceCall(remaining);
    ASSERT_TRUE(call) << "late: " << seenLate << ", behind: " << seenBehind;
    for (const auto& route : call->routes) {
      const bool isLate = *route.dest() == late;
      if (!isLate && *route.dest() != behind) {
        continue;
      }
      EXPECT_EQ("addUnicastRoutes", call->method);
      EXPECT_TRUE(call->accepted);
      ASSERT_EQ(1, route.nextHops()->size());
      const auto& nextHop = route.nextHops()->front();
      EXPECT_EQ(kLate, nextHop.neighborNodeName().value_or(""));
      EXPECT_EQ(kDutIf, nextHop.address()->ifName().value_or(""));
      EXPECT_EQ(kLateAddress, toString(*nextHop.address()));
      (isLate ? seenLate : seenBehind) = true;
    }
  }
}

TEST(SparkAdjacencyHoldE2ETest, LateNeighborNeedsHeartbeatRelease) {
  std::uint16_t kvPort{0};
  OpenrE2eLab lab{makeTopology(kvPort)};
  lab.start();
  WireObserver wire{lab.controlPort(), kvPort};
  ASSERT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, kTimeout));
  ASSERT_TRUE(awaitSnapshot([&] { return wire.initialized(); }));
  ASSERT_TRUE(lab.awaitNeighborState(kLate, "", kTimeout));

  lab.startFibServiceObservation();
  lab.setPeerHoldAdjacency(kLate, /*hold=*/true);
  lab.setLinkState(kLateLink, /*isUp=*/true);
  ASSERT_TRUE(lab.awaitNeighborState(kLate, "ESTABLISHED", kTimeout));
  ASSERT_TRUE(awaitSnapshot([&] {
    return wire.computedPair(/*dutHolds=*/true, /*lateHolds=*/false);
  }));
  ASSERT_TRUE(wire.hasPrefix(kLate, kLatePrefix));
  ASSERT_TRUE(wire.hasPrefix(kBehind, kBehindPrefix));
  const auto held = wire.readAdjacency(kDut);
  ASSERT_TRUE(held);
  ASSERT_TRUE(
      WireObserver::hasAdjacency(
          held->database, kLate, kDutIf, kLateIf, /*hold=*/true));

  // Keep the other direction held. Once DUT releases its own hold, the
  // remote advertisement still explicitly permits DUT to use the link.
  const auto reverse = wire.readAdjacency(kLate);
  ASSERT_TRUE(reverse);
  wire.publishReverseHold(*reverse);
  ASSERT_TRUE(awaitSnapshot([&] {
    return wire.computedPair(/*dutHolds=*/true, /*lateHolds=*/true);
  }));
  ASSERT_NO_FATAL_FAILURE(expectNoLateWrites(lab));
  ASSERT_TRUE(lab.awaitNeighborState(kLate, "ESTABLISHED", kTimeout));
  const auto stillHeld = wire.readAdjacency(kDut);
  ASSERT_TRUE(stillHeld);
  EXPECT_EQ(held->version, stillHeld->version);
  EXPECT_TRUE(lab.awaitRouteAbsent(kLatePrefix, kSnapshot));
  EXPECT_TRUE(lab.awaitRouteAbsent(kBehindPrefix, kSnapshot));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, kSnapshot));

  lab.setPeerHoldAdjacency(kLate, /*hold=*/false);
  ASSERT_NO_FATAL_FAILURE(expectLateWrites(lab));
  const auto released = wire.readAdjacency(kDut);
  ASSERT_TRUE(released);
  EXPECT_GT(released->version, held->version);
  EXPECT_TRUE(
      WireObserver::hasAdjacency(
          released->database, kLate, kDutIf, kLateIf, /*hold=*/false));
  EXPECT_TRUE(wire.computedPair(/*dutHolds=*/false, /*lateHolds=*/true));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, kSnapshot));
  EXPECT_TRUE(lab.awaitNeighborState(kLate, "ESTABLISHED", kTimeout));
}

} // namespace
} // namespace openr::e2e
