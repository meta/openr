/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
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
using Call = OpenrE2eLab::FibServiceCall;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;

constexpr char kReturning[] = "returning";
constexpr char kHealthy[] = "healthy";
constexpr char kReturningIf[] = "e2e-dut-1";
constexpr char kHealthyIf[] = "e2e-dut-2";
constexpr char kTarget[] = "2001:db8:190::/64";
constexpr char kControl[] = "2001:db8:191::/64";
constexpr char kMarker[] = "2001:db8:192::/64";
constexpr auto kGrace = 22s;
constexpr auto kHeartbeatHold = 18s;
constexpr auto kNegotiationHold = 4s;
constexpr auto kTimeout = 30s;
constexpr auto kReturnDelay = 8s;
constexpr auto kEarlyTolerance = 3s;
constexpr auto kLateTolerance = 5s;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);

void
configure(thrift::OpenrConfig& config) {
  config.spark_config()->hold_time_s() = kHeartbeatHold.count();
  config.spark_config()->graceful_restart_time_s() = kGrace.count();
  config.spark_config()->keepalive_time_s() = kNegotiationHold.count();
}

OpenrE2eLab::SparkEgressPacer
paceReturn(std::shared_ptr<std::atomic<bool>> hold) {
  return [hold = std::move(hold)](thrift::SparkHelloPacket& packet) {
    if (!hold->load()) {
      return true;
    }
    if (packet.handshakeMsg().has_value()) {
      return false;
    }
    if (auto hello = packet.helloMsg()) {
      /* The peer I/O sends the saved reflected return Hello before pacing. */
      hello->neighborInfos()->clear();
    }
    return true;
  };
}

Ctrl
connect(folly::EventBase& evb, std::uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return Ctrl{std::move(channel)};
}

void
expectReturningState(Ctrl& ctrl, const char* state, const char* event) {
  std::vector<thrift::SparkNeighbor> neighbors;
  ctrl.sync_getNeighbors(neighbors);
  const auto peer = std::ranges::find_if(neighbors, [](const auto& neighbor) {
    return *neighbor.nodeName() == kReturning &&
        *neighbor.localIfName() == kReturningIf;
  });
  ASSERT_NE(neighbors.end(), peer);
  EXPECT_EQ(state, *peer->state());
  EXPECT_EQ(event, *peer->event());
}

void
expectCarrierUp(Ctrl& ctrl) {
  thrift::DumpLinksReply reply;
  ctrl.sync_getInterfaces(reply);
  const auto interface = reply.interfaceDetails()->find(kReturningIf);
  ASSERT_NE(reply.interfaceDetails()->end(), interface);
  EXPECT_TRUE(*interface->second.info()->isUp());
}

bool
mentions(const Call& call, const char* prefix) {
  return std::ranges::find(call.prefixes, prefix) != call.prefixes.end();
}

std::optional<Call>
nextCall(OpenrE2eLab& lab, Clock::time_point deadline) {
  const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  return remaining > 0ms ? lab.awaitFibServiceCall(remaining) : std::nullopt;
}

void
expectAdd(
    OpenrE2eLab& lab,
    const char* prefix,
    const char* interface,
    const char* address,
    Clock::time_point deadline) {
  const auto network = folly::IPAddress::createNetwork(prefix);
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_NE("syncFib", call->method);
    ASSERT_FALSE(mentions(*call, kControl));
    if (network != folly::IPAddress::createNetwork(kTarget)) {
      ASSERT_FALSE(mentions(*call, kTarget)) << call->method;
    }
    if (!mentions(*call, prefix)) {
      continue;
    }
    EXPECT_EQ("addUnicastRoutes", call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    const auto route = std::ranges::find_if(call->routes, [&](const auto& r) {
      return toIPNetwork(*r.dest()) == network;
    });
    ASSERT_NE(call->routes.end(), route);
    ASSERT_EQ(1, route->nextHops()->size());
    const auto& nextHop = *route->nextHops()->front().address();
    EXPECT_EQ(interface, nextHop.ifName().value_or(""));
    EXPECT_EQ(address, toString(nextHop));
    return;
  }
  FAIL() << "Missing accepted FibService add for " << prefix;
}

void
expectRetainedBeforeReturn(OpenrE2eLab& lab, Clock::time_point deadline) {
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_NE("syncFib", call->method);
    ASSERT_FALSE(mentions(*call, kTarget)) << call->method;
    ASSERT_FALSE(mentions(*call, kControl)) << call->method;
  }
}

void
expectGraceDelete(OpenrE2eLab& lab, Clock::time_point restartSeen) {
  const auto deadline = restartSeen + kGrace + kLateTolerance;
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_NE("syncFib", call->method);
    ASSERT_FALSE(mentions(*call, kControl));
    ASSERT_FALSE(mentions(*call, kMarker));
    if (!mentions(*call, kTarget)) {
      continue;
    }
    EXPECT_GE(Clock::now(), restartSeen + kGrace - kEarlyTolerance);
    EXPECT_EQ("deleteUnicastRoutes", call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    EXPECT_EQ(std::vector<std::string>{kTarget}, call->prefixes);
    return;
  }
  FAIL() << "Grace expiry did not withdraw the retained route";
}

TEST(SparkGraceIncompleteE2ETest, IncompleteReturnExpiresOriginalGrace) {
  auto hold = std::make_shared<std::atomic<bool>>(false);
  OpenrE2eLab lab{"dut", configure};
  lab.addPeer(kReturning, {}, paceReturn(hold));
  lab.addPeer(kHealthy);
  lab.start();
  folly::EventBase evb;
  auto ctrl = connect(evb, lab.controlPort());
  ASSERT_TRUE(lab.awaitAdjacency(kReturning, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kHealthy, /*isUp=*/true, kTimeout));
  lab.advertisePrefix(kReturning, kTarget);
  lab.advertisePrefix(kHealthy, kControl);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kReturning}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, kTimeout));
  lab.startFibServiceObservation();

  lab.beginPeerGracefulRestart(kReturning);
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "RESTART", kTimeout));
  const auto restartSeen = Clock::now();
  /* A rearmed grace timer would now expire after the delete deadline. */
  ASSERT_NO_FATAL_FAILURE(
      expectRetainedBeforeReturn(lab, restartSeen + kReturnDelay));
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "RESTART", 1s));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kReturning}, 0ms));
  hold->store(true);
  lab.resumePeerSpark(kReturning);
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "NEGOTIATE", 6s));
  ASSERT_NO_FATAL_FAILURE(
      expectReturningState(ctrl, "NEGOTIATE", "HELLO_RCVD_INFO"));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kReturning}, 0ms));

  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "WARM", 6s));
  ASSERT_NO_FATAL_FAILURE(
      expectReturningState(ctrl, "WARM", "NEGOTIATE_TIMER_EXPIRE"));
  lab.advertisePrefix(kHealthy, kMarker);
  ASSERT_NO_FATAL_FAILURE(expectAdd(
      lab, kMarker, kHealthyIf, "fe80::202", restartSeen + kGrace - 5s));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kReturning}, 0ms));
  ASSERT_NO_FATAL_FAILURE(
      expectReturningState(ctrl, "WARM", "NEGOTIATE_TIMER_EXPIRE"));
  ASSERT_NO_FATAL_FAILURE(expectCarrierUp(ctrl));

  ASSERT_NO_FATAL_FAILURE(expectGraceDelete(lab, restartSeen));
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, 0ms));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, 0ms));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kMarker, {kHealthy}, 0ms));
  ASSERT_NO_FATAL_FAILURE(expectCarrierUp(ctrl));
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "WARM", kTimeout));
  ASSERT_NO_FATAL_FAILURE(
      expectReturningState(ctrl, "WARM", "HELLO_RCVD_NO_INFO"));

  hold->store(false);
  ASSERT_TRUE(lab.awaitNeighborState(kReturning, "ESTABLISHED", kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectAdd(
      lab, kTarget, kReturningIf, "fe80::201", Clock::now() + kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kReturning}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kHealthy}, 0ms));
}

} // namespace
} // namespace openr::e2e
