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
#include <utility>
#include <vector>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;
using FibCall = OpenrE2eLab::FibServiceCall;

struct Peer {
  const char* name;
  const char* interface;
  const char* address;
  const char* prefix;
};

constexpr Peer kSpineA{
    "spine-a", "e2e-dut-1", "fe80::201", "2001:db8:67:1::/64"};
constexpr Peer kSpineB{
    "spine-b", "e2e-dut-2", "fe80::202", "2001:db8:67:2::/64"};
constexpr Peer kHealthy{
    "healthy", "e2e-dut-3", "fe80::203", "2001:db8:67:3::/64"};
constexpr char kMarker[] = "2001:db8:67:4::/64";
constexpr auto kProgress = 5s;
constexpr auto kConvergence = 8s;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);

void
configure(thrift::OpenrConfig& config) {
  config.link_monitor_config()->linkflap_initial_backoff_ms() = 16000;
  config.link_monitor_config()->linkflap_max_backoff_ms() = 32000;
  config.spark_config()->hello_time_s() = 1;
  config.enable_rib_policy() = false;
}

thrift::DumpLinksReply
readLinks(Ctrl& ctrl) {
  thrift::DumpLinksReply links;
  ctrl.sync_getInterfaces(links);
  return links;
}

void
setCarrier(OpenrE2eLab& lab, Ctrl& ctrl, const Peer& peer, bool up) {
  lab.setLinkUp(peer.name, up);
  const auto deadline = Clock::now() + kProgress;
  do {
    const auto links = readLinks(ctrl);
    if (*links.interfaceDetails()->at(peer.interface).info()->isUp() == up) {
      return;
    }
  } while (Clock::now() < deadline);
  FAIL() << "No carrier change for " << peer.interface;
}

const thrift::UnicastRoute*
findRoute(const FibCall& call, const char* prefix) {
  const auto dest = toIpPrefix(prefix);
  const auto it = std::ranges::find_if(
      call.routes, [&](const auto& route) { return *route.dest() == dest; });
  return it == call.routes.end() ? nullptr : &*it;
}

template <typename Match>
std::optional<FibCall>
awaitCall(OpenrE2eLab& lab, Clock::time_point deadline, Match matches) {
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call || matches(*call)) {
      return call;
    }
  }
  return std::nullopt;
}

void
expectInstall(const FibCall& call, const Peer& peer, const char* prefix) {
  EXPECT_EQ("addUnicastRoutes", call.method);
  EXPECT_EQ(kFibClient, call.clientId);
  EXPECT_TRUE(call.accepted);
  const auto* route = findRoute(call, prefix);
  ASSERT_NE(nullptr, route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& address = *route->nextHops()->front().address();
  EXPECT_EQ(peer.interface, address.ifName().value_or(""));
  EXPECT_EQ(peer.address, toIPAddress(address).str());
}

void
expectWithdrawal(OpenrE2eLab& lab, const Peer& peer) {
  const auto call =
      awaitCall(lab, Clock::now() + kProgress, [&](const auto& c) {
        return c.method == "deleteUnicastRoutes" &&
            std::ranges::find(c.prefixes, peer.prefix) != c.prefixes.end();
      });
  ASSERT_TRUE(call) << "Missing withdrawal for " << peer.name;
  EXPECT_TRUE(call->accepted);
  EXPECT_EQ(kFibClient, call->clientId);
  EXPECT_TRUE(lab.awaitRouteAbsent(peer.prefix, 0ms));
}

class DualLinkDampeningE2ETest : public testing::TestWithParam<bool> {};

TEST_P(DualLinkDampeningE2ETest, ShortBackoffExpiresFirst) {
  const auto& shortPeer = GetParam() ? kSpineA : kSpineB;
  const auto& longPeer = GetParam() ? kSpineB : kSpineA;
  OpenrE2eLab lab{"dut", configure};
  for (const auto& peer : {kSpineA, kSpineB, kHealthy}) {
    lab.addPeer(peer.name);
  }
  lab.start();
  for (const auto& peer : {kSpineA, kSpineB, kHealthy}) {
    lab.advertisePrefix(peer.name, peer.prefix);
    ASSERT_TRUE(lab.awaitProgrammedRoute(peer.prefix, {peer.name}, 30s));
  }

  folly::EventBase evb;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", lab.controlPort(), 2000));
  channel->setTimeout(2000);
  Ctrl ctrl{std::move(channel)};
  lab.startFibServiceObservation();

  ASSERT_NO_FATAL_FAILURE(setCarrier(lab, ctrl, longPeer, /*up=*/false));
  ASSERT_NO_FATAL_FAILURE(expectWithdrawal(lab, longPeer));
  ASSERT_NO_FATAL_FAILURE(setCarrier(lab, ctrl, longPeer, /*up=*/true));
  ASSERT_NO_FATAL_FAILURE(setCarrier(lab, ctrl, longPeer, /*up=*/false));
  ASSERT_NO_FATAL_FAILURE(setCarrier(lab, ctrl, longPeer, /*up=*/true));
  ASSERT_NO_FATAL_FAILURE(setCarrier(lab, ctrl, shortPeer, /*up=*/false));
  ASSERT_NO_FATAL_FAILURE(expectWithdrawal(lab, shortPeer));
  ASSERT_NO_FATAL_FAILURE(setCarrier(lab, ctrl, shortPeer, /*up=*/true));
  lab.restartPeerDiscovery(shortPeer.name);
  lab.restartPeerDiscovery(longPeer.name);

  const auto links = readLinks(ctrl);
  const auto sampledAt = Clock::now();
  const auto& shortLink = links.interfaceDetails()->at(shortPeer.interface);
  const auto& longLink = links.interfaceDetails()->at(longPeer.interface);
  ASSERT_TRUE(*shortLink.info()->isUp());
  ASSERT_TRUE(*longLink.info()->isUp());
  const auto shortBackoff =
      std::chrono::milliseconds{shortLink.linkFlapBackOffMs().value_or(0)};
  const auto longBackoff =
      std::chrono::milliseconds{longLink.linkFlapBackOffMs().value_or(0)};
  SCOPED_TRACE(
      testing::Message()
      << shortPeer.name << " backoff: " << shortBackoff.count() << "ms; "
      << longPeer.name << " backoff: " << longBackoff.count() << "ms");
  ASSERT_GT(shortBackoff, kProgress);
  ASSERT_GE(longBackoff - shortBackoff, 10s);

  lab.advertisePrefix(kHealthy.name, kMarker);
  const auto marker = awaitCall(lab, sampledAt + kProgress, [&](const auto& c) {
    return findRoute(c, kMarker) || findRoute(c, shortPeer.prefix) ||
        findRoute(c, longPeer.prefix);
  });
  ASSERT_TRUE(marker) << "Missing the healthy peer's new route";
  ASSERT_EQ(nullptr, findRoute(*marker, shortPeer.prefix));
  ASSERT_EQ(nullptr, findRoute(*marker, longPeer.prefix));
  ASSERT_NO_FATAL_FAILURE(expectInstall(*marker, kHealthy, kMarker));

  const auto recovered = awaitCall(
      lab, sampledAt + shortBackoff + kConvergence, [&](const auto& c) {
        return findRoute(c, shortPeer.prefix) != nullptr;
      });
  ASSERT_TRUE(recovered) << "Short link missed its FIB readmission deadline";
  ASSERT_NO_FATAL_FAILURE(
      expectInstall(*recovered, shortPeer, shortPeer.prefix));
  const auto after = readLinks(ctrl);
  EXPECT_GT(
      after.interfaceDetails()
          ->at(longPeer.interface)
          .linkFlapBackOffMs()
          .value_or(0),
      0);
  EXPECT_FALSE(after.interfaceDetails()
                   ->at(shortPeer.interface)
                   .linkFlapBackOffMs()
                   .has_value());
  std::vector<thrift::SparkNeighbor> neighbors;
  ctrl.sync_getNeighbors(neighbors);
  const auto isPeer = [](const auto& neighbor, const Peer& peer) {
    return *neighbor.nodeName() == peer.name &&
        *neighbor.localIfName() == peer.interface;
  };
  EXPECT_TRUE(std::ranges::any_of(neighbors, [&](const auto& neighbor) {
    return isPeer(neighbor, shortPeer) && *neighbor.state() == "ESTABLISHED";
  }));
  EXPECT_TRUE(std::ranges::none_of(neighbors, [&](const auto& neighbor) {
    return isPeer(neighbor, longPeer);
  }));
  EXPECT_TRUE(lab.awaitRouteAbsent(longPeer.prefix, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthy.prefix, {kHealthy.name}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kHealthy.name}, 0ms));
}

INSTANTIATE_TEST_SUITE_P(
    SwappedRoles,
    DualLinkDampeningE2ETest,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "SpineAShort" : "SpineBShort";
    });

} // namespace
} // namespace openr::e2e
