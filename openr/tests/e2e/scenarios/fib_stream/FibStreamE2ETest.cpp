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
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using Clock = std::chrono::steady_clock;
using OpenrCtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
constexpr std::chrono::seconds kConvergenceTimeout{30};
constexpr std::chrono::milliseconds kStreamTimeout{5'000};

struct RouteSpec {
  const char* cidr;
  const char* tag;
  const char* peer;
  const char* interface;
  const char* nextHop;
};
constexpr RouteSpec kBaseline{
    "2001:db8:100::/64", "baseline", "alpha", "dut-alpha", "fe80::a2"};
constexpr RouteSpec kLive{
    "2001:db8:200::/64", "live", "beta", "dut-beta", "fe80::b2"};
constexpr RouteSpec kResumed{
    "2001:db8:300::/64", "resumed", "beta", "dut-beta", "fe80::b2"};

LinkOptions
linkTo(const RouteSpec& route, const char* dutAddress) {
  LinkOptions link;
  link.first.interfaceName = route.interface;
  link.first.addresses = {
      folly::IPAddress::createNetwork(dutAddress, -1, /*mask=*/false)};
  link.second.addresses = {folly::IPAddress::createNetwork(
      std::string{route.nextHop} + "/64", -1, /*mask=*/false)};
  return link;
}

Topology
makeTopology(bool limits) {
  NodeOptions router;
  router.customizeConfig = [limits](thrift::OpenrConfig& config) {
    config.enable_ctrl_thrift_server_limits() = limits;
  };
  return TopologyBuilder{"fib-stream"}
      .realNode("dut", router)
      .syntheticNode(kBaseline.peer)
      .syntheticNode(kLive.peer)
      .link("dut", kBaseline.peer, linkTo(kBaseline, "fe80::a1/64"))
      .link("dut", kLive.peer, linkTo(kLive, "fe80::b1/64"))
      .build();
}

void
advertise(OpenrE2eLab& lab, const RouteSpec& route) {
  PrefixOptions options;
  options.tags = {route.tag};
  lab.advertisePrefix(route.peer, route.cidr, std::move(options));
}

thrift::IpPrefix
prefixOf(const RouteSpec& route) {
  return toIpPrefix(folly::IPAddress::createNetwork(route.cidr));
}

struct ObservedRoute {
  thrift::UnicastRoute route;
  std::optional<thrift::PrefixEntry> bestRoute;
};
using Routes = std::vector<ObservedRoute>;

Routes
observed(const std::vector<thrift::UnicastRoute>& routes) {
  Routes result;
  for (const auto& route : routes) {
    result.push_back({route, std::nullopt});
  }
  return result;
}

Routes
observed(const std::vector<thrift::UnicastRouteDetail>& routes) {
  Routes result;
  for (const auto& route : routes) {
    result.push_back({*route.unicastRoute(), route.bestRoute().to_optional()});
  }
  return result;
}

const ObservedRoute*
findRoute(const Routes& routes, const thrift::IpPrefix& prefix) {
  for (const auto& route : routes) {
    if (*route.route.dest() == prefix) {
      return &route;
    }
  }
  return nullptr;
}

struct RouteChange {
  std::optional<ObservedRoute> added;
  bool deleted{false};
};

class FibSubscriber final {
 public:
  enum class Mode { NORMAL, DETAIL };
  FibSubscriber(const char* name, uint16_t port, Mode mode)
      : name(name), mode(mode), port_(port) {}
  ~FibSubscriber() {
    disconnect();
  }

  folly::coro::movable_task<Routes>
  subscribe() {
    co_return co_await co_withExecutor(thread_.getEventBase(), open());
  }

  folly::coro::movable_task<RouteChange>
  nextChange(const RouteSpec& route, const RouteSpec* absent = nullptr) {
    co_return co_await co_withExecutor(
        thread_.getEventBase(), readChange(prefixOf(route), absent));
  }

  void
  disconnect() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this]() {
      normal_.reset();
      detail_.reset();
      client_.reset();
    });
  }

  const char* const name;
  const Mode mode;

 private:
  folly::coro::movable_task<Routes>
  open() {
    auto socket = folly::AsyncSocket::newSocket(
        thread_.getEventBase(), "::1", port_, kStreamTimeout.count());
    client_ = std::make_unique<OpenrCtrlClient>(
        apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
    if (mode == Mode::DETAIL) {
      auto reply = co_await folly::coro::timeout(
          client_->co_subscribeAndGetFibDetail(), kStreamTimeout);
      detail_.emplace(std::move(reply.stream).toAsyncGenerator());
      co_return observed(*reply.response.unicastRoutes());
    }
    auto reply = co_await folly::coro::timeout(
        client_->co_subscribeAndGetFib(), kStreamTimeout);
    normal_.emplace(std::move(reply.stream).toAsyncGenerator());
    co_return observed(*reply.response.unicastRoutes());
  }

  folly::coro::movable_task<RouteChange>
  readChange(thrift::IpPrefix prefix, const RouteSpec* absent) {
    const auto deadline = Clock::now() + kStreamTimeout;
    for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      Routes adds;
      std::vector<thrift::IpPrefix> deletes;
      if (mode == Mode::DETAIL) {
        auto delta = co_await folly::coro::timeout(detail_->next(), remaining);
        if (!delta) {
          break;
        }
        adds = observed(*delta->unicastRoutesToUpdate());
        deletes = *delta->unicastRoutesToDelete();
      } else {
        auto delta = co_await folly::coro::timeout(normal_->next(), remaining);
        if (!delta) {
          break;
        }
        adds = observed(*delta->unicastRoutesToUpdate());
        deletes = *delta->unicastRoutesToDelete();
      }
      if (absent && findRoute(adds, prefixOf(*absent))) {
        throw std::runtime_error(
            std::string{name} + " replayed a withdrawn route " + absent->cidr);
      }
      const auto* added = findRoute(adds, prefix);
      const bool deleted = std::ranges::find(deletes, prefix) != deletes.end();
      if (added || deleted) {
        co_return RouteChange{
            added ? std::optional{*added} : std::nullopt, deleted};
      }
    }
    throw std::runtime_error(std::string{name} + " missed " + toString(prefix));
  }

  const uint16_t port_;
  folly::ScopedEventBaseThread thread_;
  std::unique_ptr<OpenrCtrlClient> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::RouteDatabaseDelta&&>>
      normal_;
  std::optional<folly::coro::AsyncGenerator<thrift::RouteDatabaseDeltaDetail&&>>
      detail_;
};

void
expectRoute(
    const FibSubscriber& subscriber,
    const ObservedRoute& actual,
    const RouteSpec& expected) {
  SCOPED_TRACE(subscriber.name);
  ASSERT_EQ(1, actual.route.nextHops()->size());
  const auto& address = *actual.route.nextHops()->front().address();
  EXPECT_EQ(expected.interface, address.ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{expected.nextHop}, toIPAddress(address));
  if (subscriber.mode == FibSubscriber::Mode::DETAIL) {
    ASSERT_TRUE(actual.bestRoute);
    EXPECT_EQ(prefixOf(expected), *actual.bestRoute->prefix());
    EXPECT_EQ(std::set<std::string>{expected.tag}, *actual.bestRoute->tags());
  } else {
    EXPECT_FALSE(actual.bestRoute);
  }
}

void
expectInSnapshot(
    const FibSubscriber& subscriber,
    const Routes& snapshot,
    const RouteSpec& expected) {
  const auto* route = findRoute(snapshot, prefixOf(expected));
  ASSERT_NE(nullptr, route) << subscriber.name << ": " << expected.cidr;
  expectRoute(subscriber, *route, expected);
}

void
expectAdd(
    const FibSubscriber& subscriber,
    const RouteChange& change,
    const RouteSpec& expected) {
  ASSERT_TRUE(change.added) << subscriber.name << ": " << expected.cidr;
  EXPECT_FALSE(change.deleted) << subscriber.name;
  expectRoute(subscriber, *change.added, expected);
}

void
expectDelete(const FibSubscriber& subscriber, const RouteChange& change) {
  EXPECT_FALSE(change.added) << subscriber.name;
  EXPECT_TRUE(change.deleted) << subscriber.name;
}

folly::coro::movable_task<void>
expectLiveChanges(bool limits) {
  OpenrE2eLab lab{makeTopology(limits)};
  lab.start();
  advertise(lab, kBaseline);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(
      kBaseline.cidr, {kBaseline.peer}, kConvergenceTimeout));
  FibSubscriber normal{
      "normal", lab.controlPort(), FibSubscriber::Mode::NORMAL};
  FibSubscriber detail{
      "detail", lab.controlPort(), FibSubscriber::Mode::DETAIL};
  expectInSnapshot(normal, co_await normal.subscribe(), kBaseline);
  expectInSnapshot(detail, co_await detail.subscribe(), kBaseline);

  advertise(lab, kLive);
  expectAdd(normal, co_await normal.nextChange(kLive), kLive);
  expectAdd(detail, co_await detail.nextChange(kLive), kLive);
  EXPECT_TRUE(
      lab.awaitProgrammedRoute(kLive.cidr, {kLive.peer}, kConvergenceTimeout));
  lab.withdrawPrefix(kLive.peer, kLive.cidr);
  expectDelete(normal, co_await normal.nextChange(kLive));
  expectDelete(detail, co_await detail.nextChange(kLive));
  EXPECT_TRUE(lab.awaitRouteAbsent(kLive.cidr, kConvergenceTimeout));
}

CO_TEST(FibStreamE2ETest, NormalAndDetailedStreamsReceivePeerChanges) {
  co_await expectLiveChanges(/*limits=*/false);
}

CO_TEST(FibStreamE2ETest, BoundedStreamsReceivePeerChanges) {
  co_await expectLiveChanges(/*limits=*/true);
}

CO_TEST(FibStreamE2ETest, ReconnectingDetailSubscriberGetsFreshSnapshot) {
  OpenrE2eLab lab{makeTopology(/*limits=*/true)};
  lab.start();
  advertise(lab, kBaseline);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(
      kBaseline.cidr, {kBaseline.peer}, kConvergenceTimeout));
  FibSubscriber normal{
      "continuous normal", lab.controlPort(), FibSubscriber::Mode::NORMAL};
  FibSubscriber detail{
      "reconnecting detail", lab.controlPort(), FibSubscriber::Mode::DETAIL};
  expectInSnapshot(normal, co_await normal.subscribe(), kBaseline);
  expectInSnapshot(detail, co_await detail.subscribe(), kBaseline);
  detail.disconnect();

  lab.withdrawPrefix(kBaseline.peer, kBaseline.cidr);
  expectDelete(normal, co_await normal.nextChange(kBaseline));
  CO_ASSERT_TRUE(lab.awaitRouteAbsent(kBaseline.cidr, kConvergenceTimeout));
  advertise(lab, kLive);
  expectAdd(normal, co_await normal.nextChange(kLive), kLive);
  CO_ASSERT_TRUE(
      lab.awaitProgrammedRoute(kLive.cidr, {kLive.peer}, kConvergenceTimeout));
  const auto snapshot = co_await detail.subscribe();
  EXPECT_EQ(nullptr, findRoute(snapshot, prefixOf(kBaseline)));
  expectInSnapshot(detail, snapshot, kLive);

  advertise(lab, kResumed);
  expectAdd(normal, co_await normal.nextChange(kResumed), kResumed);
  expectAdd(detail, co_await detail.nextChange(kResumed, &kBaseline), kResumed);
  EXPECT_TRUE(lab.awaitProgrammedRoute(
      kResumed.cidr, {kResumed.peer}, kConvergenceTimeout));
  EXPECT_TRUE(
      lab.awaitRouteAbsent(kBaseline.cidr, std::chrono::milliseconds{0}));
  lab.withdrawPrefix(kResumed.peer, kResumed.cidr);
  expectDelete(normal, co_await normal.nextChange(kResumed));
  expectDelete(detail, co_await detail.nextChange(kResumed));
  EXPECT_TRUE(lab.awaitRouteAbsent(kResumed.cidr, kConvergenceTimeout));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
