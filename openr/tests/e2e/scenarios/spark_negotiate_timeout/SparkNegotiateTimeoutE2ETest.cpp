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
constexpr auto kTimeout = 30s;
constexpr char kHealthy[] = "healthy";
constexpr char kCandidate[] = "candidate";
constexpr char kBaseline[] = "2001:db8:10::/64";
constexpr char kMarker[] = "2001:db8:11::/64";
constexpr char kTarget[] = "2001:db8:20::/64";

class PeerHandshakeGate {
 public:
  bool
  pace(thrift::SparkHelloPacket& packet) {
    if (phase_ == Phase::OPEN) {
      return true;
    }
    if (packet.handshakeMsg().has_value()) {
      if (!handshake_) {
        handshake_ = std::move(packet);
      }
      return false;
    }
    auto hello = packet.helloMsg();
    if (!hello.has_value()) {
      return true;
    }
    if (phase_ == Phase::WAIT_REFLECTION && reflect_.load() &&
        !hello->neighborInfos()->empty()) {
      phase_ = Phase::HOLD;
      return true;
    }
    if (phase_ == Phase::HOLD && release_.load() && handshake_) {
      /* Send the withheld handshake before any new reflected Hello. */
      packet = std::move(*handshake_);
      phase_ = Phase::OPEN;
      return true;
    }
    hello->neighborInfos()->clear();
    return true;
  }

  void
  allowReflection() {
    reflect_.store(true);
  }

  void
  release() {
    release_.store(true);
  }

 private:
  enum class Phase { WAIT_REFLECTION, HOLD, OPEN };
  // The synthetic sender serializes packet access.
  Phase phase_{Phase::WAIT_REFLECTION};
  std::optional<thrift::SparkHelloPacket> handshake_;
  std::atomic<bool> reflect_{false};
  std::atomic<bool> release_{false};
};

std::optional<thrift::SparkNeighbor>
readCandidate(std::uint16_t port) {
  folly::EventBase evb;
  constexpr int kRpcTimeoutMs = 5000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  apache::thrift::Client<thrift::OpenrCtrl> ctrl{std::move(channel)};
  std::vector<thrift::SparkNeighbor> neighbors;
  ctrl.sync_getNeighbors(neighbors);
  const auto it = std::ranges::find_if(neighbors, [](const auto& neighbor) {
    return *neighbor.nodeName() == kCandidate &&
        *neighbor.localIfName() == "e2e-dut-2";
  });
  return it == neighbors.end() ? std::nullopt : std::optional{*it};
}

void
expectAcceptedAdd(
    OpenrE2eLab& lab,
    const char* prefix,
    const char* interfaceName,
    const char* nextHop,
    bool targetHeld) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call) {
      break;
    }
    if (targetHeld) {
      ASSERT_EQ(
          call->prefixes.end(), std::ranges::find(call->prefixes, kTarget));
    }
    if (std::ranges::find(call->prefixes, prefix) == call->prefixes.end()) {
      continue;
    }
    EXPECT_EQ("addUnicastRoutes", call->method);
    EXPECT_EQ(static_cast<int16_t>(thrift::FibClient::OPENR), call->clientId);
    EXPECT_TRUE(call->accepted);
    const auto route =
        std::ranges::find_if(call->routes, [&](const auto& item) {
          return toIPNetwork(*item.dest()) ==
              folly::IPAddress::createNetwork(prefix);
        });
    ASSERT_NE(call->routes.end(), route);
    ASSERT_EQ(1, route->nextHops()->size());
    const auto& address = *route->nextHops()->front().address();
    EXPECT_EQ(interfaceName, address.ifName().value_or(""));
    EXPECT_EQ(nextHop, toString(address));
    return;
  }
  FAIL() << "Missing accepted FibService add for " << prefix;
}

TEST(SparkNegotiateTimeoutE2ETest, ValidHandshakeRecoversWarmPeerAfterTimeout) {
  OpenrE2eLab lab{"dut", [](thrift::OpenrConfig& config) {
                    config.spark_config()->keepalive_time_s() = 4;
                  }};
  lab.addPeer(kHealthy);
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kHealthy, /*isUp=*/true, kTimeout));
  lab.advertisePrefix(kHealthy, kBaseline);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kBaseline, {kHealthy}, kTimeout));
  lab.startFibServiceObservation();

  auto gate = std::make_shared<PeerHandshakeGate>();
  lab.addPeer(kCandidate, {}, [gate](thrift::SparkHelloPacket& packet) {
    return gate->pace(packet);
  });
  ASSERT_TRUE(lab.awaitNeighborState(kCandidate, "WARM", kTimeout));
  gate->allowReflection();
  ASSERT_TRUE(lab.awaitNeighborState(kCandidate, "NEGOTIATE", kTimeout));
  lab.advertisePrefix(kCandidate, kTarget);
  ASSERT_TRUE(lab.awaitNeighborState(kCandidate, "WARM", kTimeout));
  const auto expired = readCandidate(lab.controlPort());
  ASSERT_TRUE(expired);
  ASSERT_EQ("WARM", *expired->state());
  ASSERT_EQ("NEGOTIATE_TIMER_EXPIRE", *expired->event());

  lab.advertisePrefix(kHealthy, kMarker);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdd(
      lab, kMarker, "e2e-dut-1", "fe80::201", /*targetHeld=*/true));
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, 0ms));
  const auto held = readCandidate(lab.controlPort());
  ASSERT_TRUE(held);
  ASSERT_EQ("NEGOTIATE_TIMER_EXPIRE", *held->event());
  ASSERT_EQ("WARM", *held->state());

  gate->release();
  ASSERT_TRUE(lab.awaitNeighborState(kCandidate, "ESTABLISHED", kTimeout));
  const auto established = readCandidate(lab.controlPort());
  ASSERT_TRUE(established);
  EXPECT_EQ("HANDSHAKE_RCVD", *established->event());
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdd(
      lab, kTarget, "e2e-dut-2", "fe80::202", /*targetHeld=*/false));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kCandidate}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kBaseline, {kHealthy}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kHealthy}, 0ms));
}

} // namespace
} // namespace openr::e2e
