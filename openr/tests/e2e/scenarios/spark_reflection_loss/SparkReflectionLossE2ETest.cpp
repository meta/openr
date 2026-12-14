/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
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

constexpr char kDut[] = "dut";
constexpr char kSubject[] = "subject";
constexpr char kHealthy[] = "healthy";
constexpr char kSubjectIf[] = "e2e-dut-1";
constexpr char kHealthyIf[] = "e2e-dut-2";
constexpr char kTarget[] = "2001:db8:193::/64";
constexpr char kControl[] = "2001:db8:194::/64";
constexpr char kMarker[] = "2001:db8:195::/64";
constexpr auto kTimeout = 35s;
constexpr auto kHeartbeatHold = 30s;
constexpr auto kPulseToHello = 15s;
constexpr auto kHelloToDelete = 5s;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);
static_assert(kPulseToHello + kHelloToDelete < kHeartbeatHold);

class ReflectionGate {
 public:
  bool
  pace(thrift::SparkHelloPacket& packet) {
    std::lock_guard lock{mutex_};
    const auto now = Clock::now();
    if (packet.heartbeatMsg().has_value()) {
      heartbeat_ = now;
      if (firstLoss_) {
        heartbeatAfterLoss_ = true;
      }
      changed_.notify_all();
      return true;
    }
    auto hello = packet.helloMsg();
    if (!hello || *hello->restarting() ||
        hello->addressChange().value_or(false) ||
        !hello->neighborInfos()->contains(kDut)) {
      return true;
    }
    if (!armed_) {
      reflectedHello_ = true;
      changed_.notify_all();
      return true;
    }
    if (!firstLoss_) {
      if (!heartbeat_ || now - *heartbeat_ > kPulseToHello) {
        return true;
      }
      /* That heartbeat precedes this Hello in the same mock FIFO. */
      firstLoss_ = now;
      changed_.notify_all();
    }
    hello->neighborInfos()->erase(kDut);
    return true;
  }

  bool
  awaitOpenExchange() {
    std::unique_lock lock{mutex_};
    reflectedHello_ = false;
    heartbeat_.reset();
    return changed_.wait_for(
        lock, kTimeout, [this] { return reflectedHello_ && heartbeat_; });
  }

  void
  arm() {
    std::lock_guard lock{mutex_};
    heartbeat_.reset();
    armed_ = true;
  }

  std::optional<Clock::time_point>
  awaitFirstLoss() {
    std::unique_lock lock{mutex_};
    changed_.wait_for(
        lock, kTimeout, [this] { return firstLoss_.has_value(); });
    return firstLoss_;
  }

  bool
  awaitHeartbeatAfterLoss() {
    std::unique_lock lock{mutex_};
    return changed_.wait_for(lock, 15s, [this] { return heartbeatAfterLoss_; });
  }

  void
  restore() {
    std::lock_guard lock{mutex_};
    armed_ = false;
  }

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  std::optional<Clock::time_point> heartbeat_;
  std::optional<Clock::time_point> firstLoss_;
  bool reflectedHello_{false};
  bool armed_{false};
  bool heartbeatAfterLoss_{false};
};

Ctrl
connect(folly::EventBase& evb, std::uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return Ctrl{std::move(channel)};
}

std::optional<thrift::SparkNeighbor>
readSubject(Ctrl& ctrl) {
  std::vector<thrift::SparkNeighbor> neighbors;
  ctrl.sync_getNeighbors(neighbors);
  const auto peer = std::ranges::find_if(neighbors, [](const auto& candidate) {
    return *candidate.nodeName() == kSubject &&
        *candidate.localIfName() == kSubjectIf;
  });
  return peer == neighbors.end() ? std::nullopt : std::optional{*peer};
}

void
expectCarrierUp(Ctrl& ctrl) {
  thrift::DumpLinksReply reply;
  ctrl.sync_getInterfaces(reply);
  const auto it = reply.interfaceDetails()->find(kSubjectIf);
  ASSERT_NE(reply.interfaceDetails()->end(), it);
  EXPECT_TRUE(*it->second.info()->isUp());
}

std::optional<thrift::Value>
readTargetKey(Ctrl& ctrl) {
  const auto key =
      PrefixKey(kSubject, folly::IPAddress::createNetwork(kTarget), "0")
          .getPrefixKeyV2();
  thrift::Publication publication;
  ctrl.sync_getKvStoreKeyValsArea(publication, {key}, "0");
  const auto it = publication.keyVals()->find(key);
  return it == publication.keyVals()->end() ? std::nullopt
                                            : std::optional{it->second};
}

void
expectSameTargetKey(Ctrl& ctrl, const thrift::Value& expected) {
  const auto observed = readTargetKey(ctrl);
  ASSERT_TRUE(observed && observed->value().has_value());
  EXPECT_EQ(*expected.version(), *observed->version());
  EXPECT_EQ(*expected.originatorId(), *observed->originatorId());
  EXPECT_EQ(*expected.value(), *observed->value());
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
expectDelete(OpenrE2eLab& lab, Clock::time_point deadline) {
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_NE("syncFib", call->method);
    ASSERT_FALSE(mentions(*call, kControl));
    if (!mentions(*call, kTarget)) {
      continue;
    }
    EXPECT_EQ("deleteUnicastRoutes", call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    EXPECT_EQ(std::vector<std::string>{kTarget}, call->prefixes);
    return;
  }
  FAIL() << "No accepted target delete after the first unreflected Hello";
}

void
expectAdd(
    OpenrE2eLab& lab,
    const char* prefix,
    const char* interface,
    const char* address,
    bool targetHeld) {
  const auto deadline = Clock::now() + kTimeout;
  const auto network = folly::IPAddress::createNetwork(prefix);
  while (const auto call = nextCall(lab, deadline)) {
    ASSERT_NE("syncFib", call->method);
    ASSERT_FALSE(mentions(*call, kControl));
    if (targetHeld) {
      ASSERT_FALSE(mentions(*call, kTarget));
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

TEST(
    SparkReflectionLossE2ETest, AdvancingHelloWithoutReflectionWithdrawsRoute) {
  OpenrE2eLab lab{kDut, [](thrift::OpenrConfig& config) {
                    config.spark_config()->hold_time_s() =
                        kHeartbeatHold.count();
                  }};
  auto gate = std::make_shared<ReflectionGate>();
  lab.addPeer(kSubject, {}, [gate](thrift::SparkHelloPacket& packet) {
    return gate->pace(packet);
  });
  lab.addPeer(kHealthy);
  lab.start();
  folly::EventBase evb;
  auto ctrl = connect(evb, lab.controlPort());
  ASSERT_TRUE(lab.awaitAdjacency(kSubject, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kHealthy, /*isUp=*/true, kTimeout));
  lab.advertisePrefix(kSubject, kTarget);
  lab.advertisePrefix(kHealthy, kControl);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kSubject}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, kTimeout));
  ASSERT_TRUE(gate->awaitOpenExchange());
  const auto established = readSubject(ctrl);
  ASSERT_TRUE(established);
  ASSERT_EQ("ESTABLISHED", *established->state());
  const auto port = *established->openrCtrlThriftPort();
  ASSERT_GT(port, 0);
  const auto target = readTargetKey(ctrl);
  ASSERT_TRUE(target && target->value().has_value());
  lab.startFibServiceObservation();

  gate->arm();
  const auto firstLoss = gate->awaitFirstLoss();
  ASSERT_TRUE(firstLoss);
  ASSERT_NO_FATAL_FAILURE(expectDelete(lab, *firstLoss + kHelloToDelete));
  const auto lost = readSubject(ctrl);
  EXPECT_TRUE(!lost || *lost->state() != "ESTABLISHED");
  ASSERT_NO_FATAL_FAILURE(expectCarrierUp(ctrl));
  ASSERT_TRUE(gate->awaitHeartbeatAfterLoss());
  lab.advertisePrefix(kHealthy, kMarker);
  ASSERT_NO_FATAL_FAILURE(
      expectAdd(lab, kMarker, kHealthyIf, "fe80::202", /*targetHeld=*/true));
  ASSERT_TRUE(lab.awaitRouteAbsent(kTarget, 0ms));
  ASSERT_NO_FATAL_FAILURE(expectSameTargetKey(ctrl, *target));
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "WARM", kTimeout));
  const auto warm = readSubject(ctrl);
  ASSERT_TRUE(warm);
  EXPECT_EQ("HELLO_RCVD_NO_INFO", *warm->event());

  gate->restore();
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
  const auto restored = readSubject(ctrl);
  ASSERT_TRUE(restored);
  EXPECT_EQ(port, *restored->openrCtrlThriftPort());
  ASSERT_NO_FATAL_FAILURE(
      expectAdd(lab, kTarget, kSubjectIf, "fe80::201", /*targetHeld=*/false));
  ASSERT_NO_FATAL_FAILURE(expectSameTargetKey(ctrl, *target));
  ASSERT_NO_FATAL_FAILURE(expectCarrierUp(ctrl));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kSubject}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kHealthy}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kHealthy}, 0ms));
}

} // namespace
} // namespace openr::e2e
