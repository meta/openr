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
#include <map>
#include <set>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
constexpr char kDut[] = "multi-area-startup-dut";
constexpr char kDefaultArea[] = "0";
constexpr auto kTimedFallThrough = 12s;
constexpr auto kDeferredFallThrough = 90s;
constexpr auto kConvergence = 20s;
constexpr std::int32_t kRpcTimeoutMs{5000};
constexpr std::int32_t kCandidateAdjLabel{6032};
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);

struct Peer {
  const char* name;
  const char* dutIf;
  const char* peerIf;
  const char* prefix;
};

struct Area {
  const char* name;
  Peer healthy;
  Peer candidate;
  const char* dutV6;
  const char* dutV4;
  std::int32_t nodeLabel;
};

constexpr Area kA{
    "area-a",
    {"healthy-a", "dut-ha", "peer-ha", "2001:db8:a1::/64"},
    {"candidate-a", "dut-ca", "peer-ca", "2001:db8:a2::/64"},
    "fe80::a1",
    "192.0.2.10",
    4032};
constexpr Area kB{
    "area-b",
    {"healthy-b", "dut-hb", "peer-hb", "2001:db8:b1::/64"},
    {"candidate-b", "dut-cb", "peer-cb", "2001:db8:b2::/64"},
    "fe80::b1",
    "192.0.2.12",
    4033};
constexpr auto kPeers = {
    &kA.healthy, &kA.candidate, &kB.healthy, &kB.candidate};

enum class Reverse { PRESENT, MISSING };

folly::CIDRNetwork
hostAddress(const char* address, const char* mask) {
  return folly::IPAddress::createNetwork(
      std::string{address} + mask, -1, /*mask=*/false);
}

thrift::AreaConfig
areaConfig(const Area& area) {
  thrift::AreaConfig config;
  config.area_id() = area.name;
  config.include_interface_regexes() = {
      area.healthy.dutIf, area.candidate.dutIf};
  config.neighbor_regexes() = {area.healthy.name, area.candidate.name};
  return config;
}

void
addArea(TopologyBuilder& builder, const Area& area, Reverse reverse) {
  NodeOptions healthy;
  healthy.areas = {area.name};
  LinkOptions healthyLink;
  healthyLink.area = area.name;
  healthyLink.first.interfaceName = area.healthy.dutIf;
  healthyLink.second.interfaceName = area.healthy.peerIf;

  NodeOptions candidate;
  candidate.areas = {area.name};
  candidate.nodeLabel = area.nodeLabel;
  LinkOptions candidateLink;
  candidateLink.area = area.name;
  if (reverse == Reverse::MISSING) {
    // Spark accepts area 0. The healthy peer relays the named-area keys.
    candidate.areas.emplace_back(kDefaultArea);
    candidateLink.area = kDefaultArea;
  }
  candidateLink.first.interfaceName = area.candidate.dutIf;
  candidateLink.first.addresses = {
      hostAddress(area.dutV6, "/64"), hostAddress(area.dutV4, "/31")};
  candidateLink.second.interfaceName = area.candidate.peerIf;
  candidateLink.second.adjacencyLabel = kCandidateAdjLabel;

  PrefixOptions prefix;
  prefix.area = area.name;
  builder.syntheticNode(area.healthy.name, healthy)
      .syntheticNode(area.candidate.name, candidate)
      .link(kDut, area.healthy.name, healthyLink)
      .link(kDut, area.candidate.name, candidateLink)
      .prefix(area.healthy.name, area.healthy.prefix, prefix)
      .prefix(area.candidate.name, area.candidate.prefix, prefix);
}

Topology
makeTopology(
    Reverse reverseA,
    std::chrono::milliseconds fallThrough,
    std::uint16_t& port) {
  NodeOptions dut;
  dut.areas = {kA.name, kB.name, kDefaultArea};
  dut.customizeConfig = [fallThrough, &port](thrift::OpenrConfig& config) {
    port = static_cast<std::uint16_t>(
        config.thrift_server()->kvstore_peer_port().value());
    config.decision_config()->unblock_initial_routes_ms() =
        static_cast<std::int32_t>(fallThrough.count());
    config.areas() = {areaConfig(kA), areaConfig(kB)};
  };
  TopologyBuilder builder{"startup-multi-area"};
  builder.realNode(kDut, dut);
  addArea(builder, kA, reverseA);
  addArea(builder, kB, Reverse::MISSING);
  return builder.build();
}

std::string
adjKey(const char* node) {
  return std::string{"adj:"} + node;
}

std::string
prefixKey(const Area& area, const Peer& peer) {
  return PrefixKey(
             peer.name, folly::IPAddress::createNetwork(peer.prefix), area.name)
      .getPrefixKeyV2();
}

std::vector<std::string>
startupInputKeys(const Area& area) {
  return {
      adjKey(kDut),
      adjKey(area.healthy.name),
      adjKey(area.candidate.name),
      prefixKey(area, area.healthy),
      prefixKey(area, area.candidate)};
}

class KvStoreWire {
 public:
  explicit KvStoreWire(std::uint16_t port)
      : client_(connect(eventBase_, port)) {}

  thrift::KeyVals
  read(const Area& area, const std::vector<std::string>& keys) {
    thrift::Publication result;
    client_.sync_getKvStoreKeyValsArea(result, keys, area.name);
    return std::move(*result.keyVals());
  }

  void
  expectStartupInputs(std::uint16_t ctrlPort, Clock::time_point deadline) {
    folly::ScopedEventBaseThread observer;
    auto& eb = *observer.getEventBase();
    const auto remaining =
        std::chrono::floor<std::chrono::milliseconds>(deadline - Clock::now());
    ASSERT_GT(remaining, 0ms);
    ASSERT_TRUE(
        folly::coro::blockingWait(co_withExecutor(
            &eb,
            folly::coro::timeout(
                observeStartupInputs(eb, ctrlPort), remaining))));
  }

  void
  repairReverse(const Area& area) {
    const auto key = adjKey(area.candidate.name);
    const auto prior = read(area, {key});
    ASSERT_TRUE(prior.contains(key));
    const auto reverse = createAdjacency(
        kDut,
        area.candidate.peerIf,
        area.candidate.dutIf,
        area.dutV6,
        area.dutV4,
        /*metric=*/1,
        kCandidateAdjLabel);
    const auto db = createAdjDb(
        area.candidate.name,
        {reverse},
        area.nodeLabel,
        /*overLoadBit=*/false,
        area.name);
    apache::thrift::CompactSerializer serializer;
    thrift::KeySetParams params;
    params.keyVals()->emplace(
        key,
        createThriftValue(
            *prior.at(key).version() + 1,
            area.candidate.name,
            writeThriftObjStr(db, serializer)));
    params.senderId() = area.candidate.name;
    params.nodeIds() = {area.candidate.name};
    client_.sync_setKvStoreKeyVals(params, area.name);
  }

 private:
  static folly::coro::movable_task<bool>
  observeStartupInputs(folly::EventBase& eb, std::uint16_t ctrlPort) {
    apache::thrift::Client<thrift::OpenrCtrlCpp> ctrl{connect(eb, ctrlPort)};
    std::map<std::string, std::set<std::string>> pending;
    for (const auto* area : {&kA, &kB}) {
      const auto inputs = startupInputKeys(*area);
      pending[area->name].insert(inputs.begin(), inputs.end());
    }
    thrift::KeyDumpParams filter;
    filter.keys() = {"adj:", "prefix:"};
    const std::set<std::string> areas{kA.name, kB.name};
    const auto observe = [&](const thrift::Publication& pub) {
      const auto area = pending.find(*pub.area());
      if (area == pending.end()) {
        return;
      }
      for (const auto& [key, value] : *pub.keyVals()) {
        if (value.value().has_value()) {
          area->second.erase(key);
        }
      }
      if (area->second.empty()) {
        pending.erase(area);
      }
    };
    auto reply = co_await ctrl.co_subscribeAndGetAreaKvStores(filter, areas);
    for (const auto& pub : reply.response) {
      observe(pub);
    }
    auto updates = std::move(reply.stream).toAsyncGenerator();
    while (!pending.empty()) {
      auto pub = co_await updates.next();
      if (!pub) {
        co_return false;
      }
      observe(*pub);
    }
    co_return true;
  }

  static apache::thrift::RocketClientChannel::Ptr
  connect(folly::EventBase& evb, std::uint16_t port) {
    auto socket =
        folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    return channel;
  }

  folly::EventBase eventBase_;
  apache::thrift::Client<thrift::KvStoreService> client_;
};

void
expectInputs(KvStoreWire& wire, const Area& area, Reverse reverse) {
  SCOPED_TRACE(area.name);
  const auto keys = startupInputKeys(area);
  const auto values = wire.read(area, keys);
  for (const auto& key : keys) {
    ASSERT_TRUE(values.contains(key)) << key;
    ASSERT_TRUE(values.at(key).value().has_value()) << key;
  }
  apache::thrift::CompactSerializer serializer;
  const auto hasAdj = [&](const char* from, const char* to, const char* intf) {
    const auto db = readThriftObjStr<thrift::AdjacencyDatabase>(
        *values.at(adjKey(from)).value(), serializer);
    return std::ranges::any_of(*db.adjacencies(), [&](const auto& adj) {
      return *adj.otherNodeName() == to && *adj.ifName() == intf;
    });
  };
  EXPECT_TRUE(hasAdj(kDut, area.healthy.name, area.healthy.dutIf));
  EXPECT_TRUE(hasAdj(kDut, area.candidate.name, area.candidate.dutIf));
  EXPECT_TRUE(hasAdj(area.healthy.name, kDut, area.healthy.peerIf));
  EXPECT_EQ(
      reverse == Reverse::PRESENT,
      hasAdj(area.candidate.name, kDut, area.candidate.peerIf));
}

void
expectPeersUp(OpenrE2eLab& lab) {
  for (const auto* peer : kPeers) {
    ASSERT_TRUE(lab.awaitAdjacency(peer->name, /*isUp=*/true, kConvergence))
        << peer->name;
  }
}

std::chrono::milliseconds
timeLeft(Clock::time_point deadline) {
  return std::chrono::ceil<std::chrono::milliseconds>(
      std::max(Clock::duration::zero(), deadline - Clock::now()));
}

void
expectGated(OpenrE2eLab& lab, const Peer& probe, Clock::time_point deadline) {
  const auto window = timeLeft(deadline);
  ASSERT_GT(window, 0ms);
  EXPECT_FALSE(lab.awaitComputedRoute(probe.prefix, window)) << probe.prefix;
  EXPECT_FALSE(lab.awaitFibServiceCall(0ms)) << "Unexpected FibService write";
  for (const auto* peer : kPeers) {
    EXPECT_TRUE(lab.awaitComputedRouteAbsent(peer->prefix, 0ms))
        << peer->prefix;
  }
}

void
expectRoutes(
    OpenrE2eLab& lab,
    std::string_view method,
    std::initializer_list<const Peer*> peers) {
  const auto deadline = Clock::now() + kConvergence;
  std::set<std::string> pending;
  for (const auto* peer : peers) {
    ASSERT_TRUE(lab.awaitComputedRoute(peer->prefix, timeLeft(deadline)))
        << peer->prefix;
    pending.emplace(peer->prefix);
  }
  const auto expected = pending;
  while (!pending.empty()) {
    const auto window = timeLeft(deadline);
    ASSERT_GT(window, 0ms) << "Missing accepted FibService routes: "
                           << testing::PrintToString(pending);
    const auto call = lab.awaitFibServiceCall(window);
    ASSERT_TRUE(call) << "FibService did not accept all expected routes";
    EXPECT_EQ(method, call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    ASSERT_TRUE(call->accepted);
    for (const auto* peer : kPeers) {
      const auto& prefixes = call->acceptedPrefixes;
      if (std::ranges::find(prefixes, std::string_view{peer->prefix}) ==
          prefixes.end()) {
        continue;
      }
      EXPECT_TRUE(expected.contains(peer->prefix)) << peer->prefix;
      pending.erase(peer->prefix);
    }
    method = "addUnicastRoutes";
  }
  for (const auto* peer : peers) {
    EXPECT_TRUE(lab.awaitProgrammedRoute(peer->prefix, {peer->name}, 0ms))
        << peer->prefix;
  }
}

// Regression for S430957: https://www.internalfb.com/sevmanager/view/430957
TEST(StartupMultiAreaE2ETest, FallThroughBuildsRoutesOnReciprocalLinksOnly) {
  std::uint16_t port{0};
  OpenrE2eLab lab{makeTopology(Reverse::PRESENT, kTimedFallThrough, port)};
  lab.startFibServiceObservation();
  const auto earliestExpiry = Clock::now() + kTimedFallThrough;
  lab.start();
  ASSERT_NO_FATAL_FAILURE(expectPeersUp(lab));
  KvStoreWire wire{port};
  ASSERT_NO_FATAL_FAILURE(
      wire.expectStartupInputs(lab.controlPort(), earliestExpiry - 1s));
  ASSERT_NO_FATAL_FAILURE(expectInputs(wire, kA, Reverse::PRESENT));
  ASSERT_NO_FATAL_FAILURE(expectInputs(wire, kB, Reverse::MISSING));
  ASSERT_NO_FATAL_FAILURE(expectGated(lab, kA.healthy, earliestExpiry - 1s));

  ASSERT_NO_FATAL_FAILURE(
      expectRoutes(lab, "syncFib", {&kA.healthy, &kA.candidate, &kB.healthy}));
  EXPECT_GE(Clock::now(), earliestExpiry);
  EXPECT_TRUE(lab.awaitComputedRouteAbsent(kB.candidate.prefix, 500ms));
  EXPECT_TRUE(lab.awaitRouteAbsent(kB.candidate.prefix, 0ms));

  ASSERT_NO_FATAL_FAILURE(wire.repairReverse(kB));
  ASSERT_NO_FATAL_FAILURE(
      expectRoutes(lab, "addUnicastRoutes", {&kB.candidate}));
  EXPECT_TRUE(
      lab.awaitProgrammedRoute(kA.healthy.prefix, {kA.healthy.name}, 0ms));
}

TEST(StartupMultiAreaE2ETest, LastAreaRepairOpensTheGlobalStartupGate) {
  std::uint16_t port{0};
  OpenrE2eLab lab{makeTopology(Reverse::MISSING, kDeferredFallThrough, port)};
  lab.startFibServiceObservation();
  const auto earliestExpiry = Clock::now() + kDeferredFallThrough;
  lab.start();
  ASSERT_NO_FATAL_FAILURE(expectPeersUp(lab));
  KvStoreWire wire{port};
  ASSERT_NO_FATAL_FAILURE(
      wire.expectStartupInputs(lab.controlPort(), Clock::now() + kConvergence));
  ASSERT_NO_FATAL_FAILURE(expectInputs(wire, kA, Reverse::MISSING));
  ASSERT_NO_FATAL_FAILURE(expectInputs(wire, kB, Reverse::MISSING));
  ASSERT_NO_FATAL_FAILURE(expectGated(lab, kA.healthy, Clock::now() + 6s));

  ASSERT_NO_FATAL_FAILURE(wire.repairReverse(kB));
  ASSERT_NO_FATAL_FAILURE(expectInputs(wire, kB, Reverse::PRESENT));
  ASSERT_NO_FATAL_FAILURE(expectGated(lab, kB.candidate, Clock::now() + 2s));

  ASSERT_NO_FATAL_FAILURE(wire.repairReverse(kA));
  ASSERT_NO_FATAL_FAILURE(expectRoutes(lab, "syncFib", kPeers));
  EXPECT_LT(Clock::now(), earliestExpiry);
}

} // namespace
} // namespace openr::e2e
