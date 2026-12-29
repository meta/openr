/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using FibCall = OpenrE2eLab::FibServiceCall;
using OpenrCtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;

constexpr auto kDeleteDelay = 6'000ms;
constexpr auto kStreamTimeout = 4'000ms;
constexpr auto kConvergence = 30s;
constexpr auto kEarlyMargin = 100ms;
constexpr auto kExpiryGrace = 1s;
constexpr char kTarget[] = "2001:db8:101::/64";
constexpr char kControl[] = "2001:db8:102::/64";
constexpr char kDelete[] = "deleteUnicastRoutes";
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);

struct Peer {
  const char* name;
  const char* dutInterface;
  const char* dutAddress;
  const char* nextHop;
};
constexpr Peer kAlpha{"alpha", "dut-alpha", "fe80::a1/64", "fe80::a2"};
constexpr Peer kBeta{"beta", "dut-beta", "fe80::b1/64", "fe80::b2"};

LinkOptions
linkTo(const Peer& peer) {
  LinkOptions link;
  link.first.interfaceName = peer.dutInterface;
  link.first.addresses = {
      folly::IPAddress::createNetwork(peer.dutAddress, -1, /*mask=*/false)};
  link.second.addresses = {folly::IPAddress::createNetwork(
      std::string{peer.nextHop} + "/64", -1, /*mask=*/false)};
  return link;
}

Topology
makeTopology() {
  NodeOptions dut;
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.route_delete_delay_ms() = kDeleteDelay.count();
  };
  return TopologyBuilder{"fib-delete-delay"}
      .realNode("dut", dut)
      .syntheticNode(kAlpha.name)
      .syntheticNode(kBeta.name)
      .link("dut", kAlpha.name, linkTo(kAlpha))
      .link("dut", kBeta.name, linkTo(kBeta))
      .build();
}

thrift::IpPrefix
prefixOf(const char* cidr) {
  return toIpPrefix(folly::IPAddress::createNetwork(cidr));
}

using Routes = std::vector<thrift::UnicastRoute>;

const thrift::UnicastRoute*
findRoute(const Routes& routes, const thrift::IpPrefix& prefix) {
  const auto route = std::ranges::find_if(routes, [&](const auto& candidate) {
    return *candidate.dest() == prefix;
  });
  return route == routes.end() ? nullptr : &*route;
}

void
expectNextHop(const thrift::UnicastRoute* route, const Peer& peer) {
  ASSERT_NE(nullptr, route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& address = *route->nextHops()->front().address();
  EXPECT_EQ(peer.dutInterface, address.ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{peer.nextHop}, toIPAddress(address));
}

struct RouteChange {
  std::optional<thrift::UnicastRoute> update;
  bool withdrawn;
};

class FibStream final {
 public:
  ~FibStream() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this] {
      updates_.reset();
      client_.reset();
    });
  }

  folly::coro::movable_task<Routes>
  subscribe(std::uint16_t port) {
    co_return co_await co_withExecutor(thread_.getEventBase(), open(port));
  }

  folly::coro::movable_task<RouteChange>
  nextChange(const char* cidr) {
    co_return co_await co_withExecutor(
        thread_.getEventBase(), readChange(prefixOf(cidr)));
  }

 private:
  folly::coro::movable_task<Routes>
  open(std::uint16_t port) {
    auto socket = folly::AsyncSocket::newSocket(
        thread_.getEventBase(), "::1", port, kStreamTimeout.count());
    client_ = std::make_unique<OpenrCtrlClient>(
        apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
    auto reply = co_await folly::coro::timeout(
        client_->co_subscribeAndGetFib(), kStreamTimeout);
    updates_.emplace(std::move(reply.stream).toAsyncGenerator());
    co_return *reply.response.unicastRoutes();
  }

  folly::coro::movable_task<RouteChange>
  readChange(thrift::IpPrefix prefix) {
    const auto deadline = Clock::now() + kStreamTimeout;
    for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      auto delta = co_await folly::coro::timeout(updates_->next(), remaining);
      if (!delta) {
        break;
      }
      const auto* update = findRoute(*delta->unicastRoutesToUpdate(), prefix);
      const auto& deletes = *delta->unicastRoutesToDelete();
      const bool withdrawn =
          std::ranges::find(deletes, prefix) != deletes.end();
      if (update || withdrawn) {
        co_return RouteChange{
            update ? std::optional{*update} : std::nullopt, withdrawn};
      }
    }
    throw std::runtime_error("OpenrCtrl FIB stream missed route change");
  }

  folly::ScopedEventBaseThread thread_;
  std::unique_ptr<OpenrCtrlClient> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::RouteDatabaseDelta&&>>
      updates_;
};

class FibDeleteDelayE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.startFibServiceObservation();
    lab_.start();
    const auto sync =
        awaitFibCall("syncFib", /*prefix=*/"", Clock::now() + kConvergence);
    ASSERT_TRUE(sync) << "FibService did not receive initial syncFib";
    ASSERT_EQ(kFibClient, sync->clientId);
    ASSERT_TRUE(sync->accepted);

    ASSERT_TRUE(lab_.awaitAdjacency(kAlpha.name, /*isUp=*/true, kConvergence));
    ASSERT_TRUE(lab_.awaitAdjacency(kBeta.name, /*isUp=*/true, kConvergence));
    lab_.advertisePrefix(kAlpha.name, kTarget);
    ASSERT_TRUE(
        lab_.awaitProgrammedRoute(kTarget, {kAlpha.name}, kConvergence));
  }

  folly::coro::movable_task<void>
  subscribeAndAwaitControl(FibStream& stream) {
    const auto snapshot = co_await stream.subscribe(lab_.controlPort());
    expectNextHop(findRoute(snapshot, prefixOf(kTarget)), kAlpha);
    CO_ASSERT_EQ(nullptr, findRoute(snapshot, prefixOf(kControl)));

    /* The live control add orders earlier target adds before the withdrawal. */
    lab_.advertisePrefix(kBeta.name, kControl);
    const auto control = co_await stream.nextChange(kControl);
    CO_ASSERT_FALSE(control.withdrawn);
    expectNextHop(control.update ? &*control.update : nullptr, kBeta);
    CO_ASSERT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta.name}, 0ms));
    lab_.startFibServiceObservation();
  }

  folly::coro::movable_task<void>
  expectStreamWithdrawal(FibStream& stream) {
    const auto change = co_await stream.nextChange(kTarget);
    EXPECT_TRUE(change.withdrawn) << "OpenrCtrl FIB stream: " << kTarget;
    EXPECT_FALSE(change.update);
  }

  std::optional<FibCall>
  awaitFibCall(
      std::string_view method,
      std::string_view prefix,
      Clock::time_point deadline) {
    for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      auto call = lab_.awaitFibServiceCall(remaining);
      if (!call) {
        break;
      }
      if (call->method == kDelete) {
        EXPECT_TRUE(
            std::ranges::find(call->prefixes, std::string_view{kControl}) ==
            call->prefixes.end())
            << "FibService received a delete for the unaffected route";
      }
      if ((method.empty() || call->method == method) &&
          (prefix.empty() ||
           std::ranges::find(call->prefixes, prefix) != call->prefixes.end())) {
        return call;
      }
    }
    return std::nullopt;
  }

  void
  expectDelete(const FibCall& call, bool accepted) {
    EXPECT_EQ(kDelete, call.method);
    EXPECT_EQ(kFibClient, call.clientId);
    EXPECT_EQ(std::vector<std::string>{kTarget}, call.prefixes);
    EXPECT_EQ(accepted, call.accepted);
    EXPECT_EQ(
        accepted ? std::vector<std::string>{kTarget}
                 : std::vector<std::string>{},
        call.acceptedPrefixes);
  }

  void
  expectControlInstalled() {
    EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta.name}, 0ms));
  }

  OpenrE2eLab lab_{makeTopology()};
};

CO_TEST_F(FibDeleteDelayE2ETest, StreamWithdrawsBeforePlatformDeletes) {
  FibStream stream;
  co_await subscribeAndAwaitControl(stream);

  const auto withdrawalStarted = Clock::now();
  lab_.withdrawPrefix(kAlpha.name, kTarget);
  co_await expectStreamWithdrawal(stream);
  CO_ASSERT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kAlpha.name}, 0ms));
  expectControlInstalled();

  const auto earliestExpiry = withdrawalStarted + kDeleteDelay;
  CO_ASSERT_FALSE(awaitFibCall(kDelete, kTarget, earliestExpiry - kEarlyMargin))
      << "FibService received a delete before the configured delay";
  const auto deleted =
      awaitFibCall(kDelete, kTarget, earliestExpiry + kConvergence);
  CO_ASSERT_TRUE(deleted) << "FibService did not receive the delayed delete";
  expectDelete(*deleted, /*accepted=*/true);
  EXPECT_TRUE(lab_.awaitRouteAbsent(kTarget, 0ms));
  expectControlInstalled();
}

CO_TEST_F(FibDeleteDelayE2ETest, ReannounceViaDifferentPeerSupersedesDelete) {
  FibStream stream;
  co_await subscribeAndAwaitControl(stream);

  const auto withdrawalStarted = Clock::now();
  lab_.withdrawPrefix(kAlpha.name, kTarget);
  co_await expectStreamWithdrawal(stream);
  const auto withdrawalObserved = Clock::now();
  CO_ASSERT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kAlpha.name}, 0ms));

  lab_.advertisePrefix(kBeta.name, kTarget);
  const auto earliestExpiry = withdrawalStarted + kDeleteDelay;
  const auto replacement = awaitFibCall(/*method=*/"", kTarget, earliestExpiry);
  CO_ASSERT_TRUE(replacement && replacement->accepted)
      << "FibService did not accept the replacement before the earliest expiry";
  CO_ASSERT_EQ("addUnicastRoutes", replacement->method);
  CO_ASSERT_LT(Clock::now(), earliestExpiry);
  EXPECT_EQ(kFibClient, replacement->clientId);
  expectNextHop(findRoute(replacement->routes, prefixOf(kTarget)), kBeta);
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kBeta.name}, 0ms));
  const auto change = co_await stream.nextChange(kTarget);
  EXPECT_FALSE(change.withdrawn);
  expectNextHop(change.update ? &*change.update : nullptr, kBeta);

  /* FIB starts the delay before it publishes the stream withdrawal. */
  const auto pastExpiry = withdrawalObserved + kDeleteDelay + kExpiryGrace;
  EXPECT_FALSE(awaitFibCall(kDelete, kTarget, pastExpiry))
      << "FibService received the stale delete for the replacement route";
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kBeta.name}, 0ms));
  expectControlInstalled();
}

CO_TEST_F(FibDeleteDelayE2ETest, RejectedDueDeleteRetriesAfterWriteRecovery) {
  FibStream stream;
  co_await subscribeAndAwaitControl(stream);
  lab_.setFibServiceWriteHealthy(/*isHealthy=*/false);

  const auto withdrawalStarted = Clock::now();
  lab_.withdrawPrefix(kAlpha.name, kTarget);
  co_await expectStreamWithdrawal(stream);
  const auto earliestExpiry = withdrawalStarted + kDeleteDelay;
  CO_ASSERT_FALSE(awaitFibCall(kDelete, kTarget, earliestExpiry - kEarlyMargin))
      << "FibService received a delete before the configured delay";
  const auto rejected =
      awaitFibCall(kDelete, kTarget, earliestExpiry + kConvergence);
  CO_ASSERT_TRUE(rejected) << "FibService did not receive the due delete";
  expectDelete(*rejected, /*accepted=*/false);
  CO_ASSERT_TRUE(lab_.awaitProgrammedRoute(kTarget, {kAlpha.name}, 0ms));
  expectControlInstalled();

  lab_.setFibServiceWriteHealthy(/*isHealthy=*/true);
  const auto deadline = Clock::now() + kConvergence;
  while (const auto retry = awaitFibCall(kDelete, kTarget, deadline)) {
    if (retry->accepted) {
      expectDelete(*retry, /*accepted=*/true);
      EXPECT_TRUE(lab_.awaitRouteAbsent(kTarget, 0ms));
      expectControlInstalled();
      co_return;
    }
    expectDelete(*retry, /*accepted=*/false);
  }
  CO_FAIL() << "FibService did not accept a retry of the due delete";
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
