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
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>
#include <openr/tests/e2e/scenarios/observers/PeerPrefixReader.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = 20s;
constexpr char kDut[] = "dut";
constexpr char kOrigin[] = "origin";
constexpr char kReceiver[] = "receiver";
constexpr char kAreaA[] = "A";
constexpr char kAreaB[] = "B";
constexpr char kSupport[] = "2001:db8:100:1::1/128";
constexpr char kAggregate[] = "2001:db8:100::/48";
constexpr char kWitness[] = "2001:db8:100:1::/64";
constexpr char kLatest[] = "2001:db8:200::/64";
constexpr char kMarker[] = "2001:db8:300::/64";

thrift::OriginatedPrefix
aggregate(const char* prefix, bool installToFib) {
  thrift::OriginatedPrefix entry;
  entry.prefix() = prefix;
  entry.minimum_supporting_routes() = 1;
  entry.install_to_fib() = installToFib;
  return entry;
}

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kAreaA, kAreaB};
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_rib_policy() = false;
    config.originated_prefixes() = std::vector{
        aggregate(kAggregate, /*installToFib=*/true),
        aggregate(kWitness, /*installToFib=*/false)};
  };
  NodeOptions origin;
  origin.areas = {kAreaA};
  NodeOptions receiver;
  receiver.areas = {kAreaB};
  return TopologyBuilder{"fib-resync-consumers"}
      .realNode(kDut, dut)
      .syntheticNode(kOrigin, origin)
      .syntheticNode(kReceiver, receiver)
      .link(kDut, kOrigin, LinkOptions{.area = kAreaA})
      .link(kDut, kReceiver, LinkOptions{.area = kAreaB})
      .build();
}

struct SeenChanges {
  bool removedSupport{false};
  bool addedLatest{false};
  bool removedAggregate{false};
  bool sawMarker{false};
};

class FibSubscriber {
 public:
  explicit FibSubscriber(std::uint16_t port) : port_{port} {}
  ~FibSubscriber() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this] {
      normal_.reset();
      detail_.reset();
      client_.reset();
    });
  }

  folly::coro::movable_task<std::vector<thrift::IpPrefix>>
  subscribe(bool detail) {
    co_return co_await co_withExecutor(thread_.getEventBase(), open(detail));
  }

  folly::coro::movable_task<SeenChanges>
  readThroughMarker() {
    if (normal_) {
      co_return co_await co_withExecutor(
          thread_.getEventBase(), collect(*normal_));
    }
    co_return co_await co_withExecutor(
        thread_.getEventBase(), collect(*detail_));
  }

 private:
  folly::coro::movable_task<std::vector<thrift::IpPrefix>>
  open(bool detail) {
    auto socket = folly::AsyncSocket::newSocket(
        thread_.getEventBase(), "::1", port_, 5000);
    client_ = std::make_unique<apache::thrift::Client<thrift::OpenrCtrlCpp>>(
        apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
    std::vector<thrift::IpPrefix> prefixes;
    if (detail) {
      auto reply = co_await folly::coro::timeout(
          client_->co_subscribeAndGetFibDetail(), kTimeout);
      for (const auto& route : *reply.response.unicastRoutes()) {
        prefixes.push_back(*route.unicastRoute()->dest());
      }
      detail_.emplace(std::move(reply.stream).toAsyncGenerator());
    } else {
      auto reply = co_await folly::coro::timeout(
          client_->co_subscribeAndGetFib(), kTimeout);
      for (const auto& route : *reply.response.unicastRoutes()) {
        prefixes.push_back(*route.dest());
      }
      normal_.emplace(std::move(reply.stream).toAsyncGenerator());
    }
    co_return prefixes;
  }

  static const thrift::UnicastRoute&
  routeOf(const thrift::UnicastRoute& route) {
    return route;
  }

  static const thrift::UnicastRoute&
  routeOf(const thrift::UnicastRouteDetail& route) {
    return *route.unicastRoute();
  }

  template <typename Stream>
  static folly::coro::movable_task<SeenChanges>
  collect(Stream& stream) {
    const auto deadline = Clock::now() + kTimeout;
    SeenChanges seen;
    for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      auto delta = co_await folly::coro::timeout(stream.next(), remaining);
      if (!delta) {
        break;
      }
      const auto& deletes = *delta->unicastRoutesToDelete();
      seen.removedSupport |=
          std::ranges::find(deletes, toIpPrefix(kSupport)) != deletes.end();
      seen.removedAggregate |=
          std::ranges::find(deletes, toIpPrefix(kAggregate)) != deletes.end();
      for (const auto& update : *delta->unicastRoutesToUpdate()) {
        const auto& route = routeOf(update);
        if (*route.dest() == toIpPrefix(kLatest)) {
          EXPECT_EQ(1, route.nextHops()->size());
          seen.addedLatest = true;
        }
        seen.sawMarker |= *route.dest() == toIpPrefix(kMarker);
      }
      if (seen.sawMarker) {
        break;
      }
    }
    co_return seen;
  }

  const std::uint16_t port_;
  folly::ScopedEventBaseThread thread_;
  std::unique_ptr<apache::thrift::Client<thrift::OpenrCtrlCpp>> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::RouteDatabaseDelta&&>>
      normal_;
  std::optional<folly::coro::AsyncGenerator<thrift::RouteDatabaseDeltaDetail&&>>
      detail_;
};

bool
includes(const std::vector<std::string>& names, std::string_view value) {
  return std::ranges::find(names, value) != names.end();
}

template <typename Predicate>
bool
awaitWrite(OpenrE2eLab& lab, Predicate matches) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call) {
      return false;
    }
    if (matches(*call)) {
      return true;
    }
  }
  return false;
}

void
expectConsumerChanges(const SeenChanges& seen, const char* observer) {
  SCOPED_TRACE(observer);
  EXPECT_TRUE(seen.sawMarker);
  EXPECT_TRUE(seen.removedSupport);
  EXPECT_TRUE(seen.addedLatest);
  EXPECT_TRUE(seen.removedAggregate);
}

CO_TEST(FibResyncConsumerE2ETest, AcceptedResyncPublishesChangesToConsumers) {
  OpenrE2eLab lab{makeTopology()};
  lab.start();
  const PrefixOptions areaA{.area = kAreaA};
  lab.advertisePrefix(kOrigin, kSupport, areaA);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kSupport, {kOrigin}, kTimeout));
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kAggregate, {}, kTimeout));
  for (const auto* prefix : {kSupport, kAggregate, kWitness}) {
    CO_ASSERT_TRUE(lab.awaitPeerPrefix(
        kReceiver, prefix, /*isAdvertised=*/true, kTimeout));
  }
  PeerPrefixReader receiver{lab.controlPort(), kReceiver, kAreaB};

  FibSubscriber normal{lab.controlPort()};
  FibSubscriber detail{lab.controlPort()};
  const auto normalSnapshot = co_await normal.subscribe(/*detail=*/false);
  const auto detailSnapshot = co_await detail.subscribe(/*detail=*/true);
  for (const auto* snapshot : {&normalSnapshot, &detailSnapshot}) {
    EXPECT_NE(
        snapshot->end(), std::ranges::find(*snapshot, toIpPrefix(kSupport)));
  }

  lab.startFibServiceObservation();
  lab.setFibServiceWriteHealthy(/*isHealthy=*/false);
  lab.restartFibService();
  CO_ASSERT_TRUE(awaitWrite(lab, [](const FibCall& call) {
    return call.method == "syncFib" && !call.accepted &&
        includes(call.prefixes, kSupport);
  }));
  lab.withdrawPrefix(kOrigin, kSupport, areaA);
  lab.advertisePrefix(kOrigin, kLatest, areaA);
  const auto latestSync = [](const FibCall& call) {
    return call.method == "syncFib" && includes(call.prefixes, kLatest) &&
        !includes(call.prefixes, kSupport);
  };
  CO_ASSERT_TRUE(awaitWrite(lab, [&](const FibCall& call) {
    return !call.accepted && latestSync(call);
  }));

  lab.setFibServiceWriteHealthy(/*isHealthy=*/true);
  CO_ASSERT_TRUE(awaitWrite(lab, [&](const FibCall& call) {
    return call.accepted && latestSync(call);
  }));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kLatest, {kOrigin}, 0ms));
  EXPECT_TRUE(lab.awaitRouteAbsent(kSupport, 0ms));
  EXPECT_TRUE(awaitWrite(lab, [](const FibCall& call) {
    return call.accepted && call.method == "deleteUnicastRoutes" &&
        includes(call.prefixes, kAggregate);
  }));

  lab.advertisePrefix(kOrigin, kMarker, areaA);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kMarker, {kOrigin}, kTimeout));
  CO_ASSERT_TRUE(
      lab.awaitPeerPrefix(kReceiver, kMarker, /*isAdvertised=*/true, kTimeout));
  expectConsumerChanges(
      co_await normal.readThroughMarker(), "normal FIB stream");
  expectConsumerChanges(
      co_await detail.readThroughMarker(), "detail FIB stream");

  for (const auto* prefix : {kSupport, kAggregate, kWitness}) {
    const auto value = receiver.read(kDut, prefix);
    EXPECT_TRUE(value && *value->database.deletePrefix()) << prefix;
  }
  const auto latest = receiver.read(kDut, kLatest);
  CO_ASSERT_TRUE(latest && !*latest->database.deletePrefix());
  CO_ASSERT_EQ(1, latest->database.prefixEntries()->size());
  const auto& entry = latest->database.prefixEntries()->front();
  EXPECT_EQ(toIpPrefix(kLatest), *entry.prefix());
  EXPECT_EQ(thrift::PrefixType::RIB, *entry.type());
  EXPECT_EQ((std::vector<std::string>{kAreaA}), *entry.area_stack());
}

} // namespace
} // namespace openr::e2e
