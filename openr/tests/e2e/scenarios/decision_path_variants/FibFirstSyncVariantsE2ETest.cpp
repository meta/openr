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
#include <openr/if/gen-cpp2/FibService.h>
#include <openr/if/gen-cpp2/Network_types.h>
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
using FibCall = OpenrE2eLab::FibServiceCall;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using FibClient = apache::thrift::Client<thrift::FibService>;
constexpr auto kTimeout = 20s;
constexpr auto kRpcWindow = 5s;
constexpr auto kNoWriteWindow = 1s;
constexpr auto kOpenrClient =
    static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "returning-peer";
constexpr char kControlPeer[] = "control-peer";
constexpr char kRetained[] = "2001:db8:10::1/128";
constexpr char kControl[] = "2001:db8:20::1/128";
constexpr char kPeerIf[] = "out-peer";
constexpr char kPeerV6[] = "fe80::a2";
constexpr char kControlIf[] = "out-control";
constexpr char kControlV6[] = "fe80::b2";
constexpr char kOldIf[] = "old-interface";
constexpr char kOldHop[] = "fe80::ff";

using NextHop = std::pair<std::string, folly::IPAddress>;

enum class Mode { WRITE, RETAIN, CLEAR, RETRY_CLEAR };

thrift::IpPrefix
prefixOf(const char* prefix) {
  return toIpPrefix(folly::IPAddress::createNetwork(prefix));
}

LinkOptions
linkTo(const char* interface, const char* dutAddress, const char* peerAddress) {
  LinkOptions link;
  link.first.interfaceName = interface;
  link.first.addresses = {folly::IPAddress::createNetwork(
      std::string{dutAddress} + "/64", -1, /*mask=*/false)};
  link.second.addresses = {folly::IPAddress::createNetwork(
      std::string{peerAddress} + "/64", -1, /*mask=*/false)};
  return link;
}

Topology
makeTopology(OpenrE2eLab::ConfigCustomizer configure) {
  NodeOptions dut;
  dut.customizeConfig = std::move(configure);
  return TopologyBuilder{"fib-first-sync-variants"}
      .realNode(kDut, dut)
      .syntheticNode(kPeer)
      .syntheticNode(kControlPeer)
      .link(kDut, kPeer, linkTo(kPeerIf, "fe80::a1", kPeerV6))
      .link(kDut, kControlPeer, linkTo(kControlIf, "fe80::b1", kControlV6))
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  const auto timeout =
      std::chrono::duration_cast<std::chrono::milliseconds>(kRpcWindow).count();
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, timeout);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(timeout);
  return channel;
}

std::optional<NextHop>
readNextHop(const thrift::UnicastRoute& route) {
  if (route.nextHops()->size() != 1) {
    return std::nullopt;
  }
  const auto& address = *route.nextHops()->front().address();
  return NextHop{address.ifName().value_or(""), toIPAddress(address)};
}

class FirstSyncLab final {
 public:
  explicit FirstSyncLab(Mode mode)
      : lab{makeTopology([this, mode](thrift::OpenrConfig& config) {
          config.dryrun() = mode != Mode::WRITE;
          config.enable_clear_fib_state() =
              mode == Mode::CLEAR || mode == Mode::RETRY_CLEAR;
          /* The lab's loopback FibService is running before the DUT starts. */
          fibPort_ = *config.fib_port();
          seedRetainedRoute();
          lab.startFibServiceObservation();
          if (mode == Mode::RETRY_CLEAR) {
            lab.setFibServiceWriteHealthy(/*isHealthy=*/false);
          }
        })} {}

  std::optional<NextHop>
  retainedNextHop() {
    folly::EventBase evb;
    FibClient client{connect(evb, fibPort_)};
    std::vector<thrift::UnicastRoute> table;
    client.sync_getRouteTableByClient(table, kOpenrClient);
    const auto prefix = prefixOf(kRetained);
    const auto found = std::ranges::find_if(
        table, [&](const auto& route) { return *route.dest() == prefix; });
    if (found == table.end()) {
      return std::nullopt;
    }
    auto nextHop = readNextHop(*found);
    if (!nextHop) {
      throw std::runtime_error(
          "Retained route has an unexpected next-hop count");
    }
    return nextHop;
  }

  OpenrE2eLab lab;

 private:
  void
  seedRetainedRoute() {
    thrift::NextHopThrift nh;
    nh.address() = toBinaryAddress(folly::IPAddress{kOldHop});
    nh.address()->ifName() = kOldIf;
    thrift::UnicastRoute retained;
    retained.dest() = prefixOf(kRetained);
    retained.nextHops()->push_back(std::move(nh));
    folly::EventBase evb;
    FibClient client{connect(evb, fibPort_)};
    client.sync_addUnicastRoutes(kOpenrClient, {retained});
    if (retainedNextHop() != NextHop{kOldIf, folly::IPAddress{kOldHop}}) {
      throw std::runtime_error(
          "Fixture did not seed the retained FibService route");
    }
  }

  std::uint16_t fibPort_{0};
};

void
expectEmptySync(const FibCall& call, bool accepted) {
  EXPECT_EQ("syncFib", call.method);
  EXPECT_EQ(kOpenrClient, call.clientId);
  EXPECT_EQ(accepted, call.accepted);
  EXPECT_TRUE(call.prefixes.empty());
  EXPECT_TRUE(call.routes.empty());
  EXPECT_TRUE(call.acceptedPrefixes.empty());
  EXPECT_TRUE(call.failedAddPrefixes.empty());
  EXPECT_TRUE(call.failedDeletePrefixes.empty());
}

void
expectClear(FirstSyncLab& setup, bool rejectFirst) {
  if (rejectFirst) {
    const auto first = setup.lab.awaitFibServiceCall(kTimeout);
    ASSERT_TRUE(first) << "FibService did not see the initial clear attempt";
    expectEmptySync(*first, /*accepted=*/false);
    EXPECT_EQ(
        (NextHop{kOldIf, folly::IPAddress{kOldHop}}), setup.retainedNextHop());
    setup.lab.setFibServiceWriteHealthy(/*isHealthy=*/true);
  }
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
    const auto call = setup.lab.awaitFibServiceCall(remaining);
    ASSERT_TRUE(call) << "FibService did not accept the empty sync";
    if (call->accepted) {
      expectEmptySync(*call, /*accepted=*/true);
      EXPECT_FALSE(setup.retainedNextHop());
      return;
    }
    ASSERT_TRUE(rejectFirst);
    expectEmptySync(*call, /*accepted=*/false);
  }
  FAIL() << "FibService did not accept the empty sync";
}

folly::coro::movable_task<thrift::RouteDatabaseDelta>
nextDelta(
    folly::coro::AsyncGenerator<thrift::RouteDatabaseDelta&&>& stream,
    const char* target) {
  const auto prefix = prefixOf(target);
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
    auto delta = co_await folly::coro::timeout(stream.next(), remaining);
    if (!delta) {
      break;
    }
    const auto& deletes = *delta->unicastRoutesToDelete();
    if (std::ranges::find(deletes, prefix) != deletes.end() ||
        std::ranges::any_of(
            *delta->unicastRoutesToUpdate(),
            [&](const auto& route) { return *route.dest() == prefix; })) {
      co_return std::move(*delta);
    }
  }
  throw std::runtime_error(std::string{"OpenrCtrl stream missed "} + target);
}

folly::coro::movable_task<void>
expectShadowDeltas(FirstSyncLab& setup, folly::EventBase& evb) {
  CtrlClient client{connect(evb, setup.lab.controlPort())};
  auto reply =
      co_await folly::coro::timeout(client.co_subscribeAndGetFib(), kRpcWindow);
  EXPECT_TRUE(reply.response.unicastRoutes()->empty());
  auto stream = std::move(reply.stream).toAsyncGenerator();

  /* Anchor the target changes after a logical Fib update. */
  setup.lab.advertisePrefix(kControlPeer, kControl);
  const auto marker = co_await nextDelta(stream, kControl);
  CO_ASSERT_EQ(1, marker.unicastRoutesToUpdate()->size());
  EXPECT_EQ(
      prefixOf(kControl), *marker.unicastRoutesToUpdate()->front().dest());
  EXPECT_EQ(
      (NextHop{kControlIf, folly::IPAddress{kControlV6}}),
      readNextHop(marker.unicastRoutesToUpdate()->front()));

  setup.lab.advertisePrefix(kPeer, kRetained);
  const auto add = co_await nextDelta(stream, kRetained);
  CO_ASSERT_EQ(1, add.unicastRoutesToUpdate()->size());
  EXPECT_EQ(prefixOf(kRetained), *add.unicastRoutesToUpdate()->front().dest());
  EXPECT_EQ(
      (NextHop{kPeerIf, folly::IPAddress{kPeerV6}}),
      readNextHop(add.unicastRoutesToUpdate()->front()));
  EXPECT_TRUE(add.unicastRoutesToDelete()->empty());

  setup.lab.withdrawPrefix(kPeer, kRetained);
  const auto remove = co_await nextDelta(stream, kRetained);
  EXPECT_EQ(std::vector{prefixOf(kRetained)}, *remove.unicastRoutesToDelete());
  EXPECT_TRUE(remove.unicastRoutesToUpdate()->empty());
}

folly::coro::movable_task<void>
verifyDryRun(Mode mode) {
  FirstSyncLab setup{mode};
  setup.lab.start();
  CO_ASSERT_TRUE(setup.lab.awaitAdjacency(kPeer, /*isUp=*/true, kTimeout));
  CO_ASSERT_TRUE(
      setup.lab.awaitAdjacency(kControlPeer, /*isUp=*/true, kTimeout));
  if (mode != Mode::RETAIN) {
    expectClear(setup, mode == Mode::RETRY_CLEAR);
    CO_ASSERT_FALSE(testing::Test::HasFatalFailure());
  }
  folly::ScopedEventBaseThread thread;
  auto& evb = *thread.getEventBase();
  co_await co_withExecutor(&evb, expectShadowDeltas(setup, evb));

  EXPECT_FALSE(setup.lab.awaitFibServiceCall(kNoWriteWindow));
  if (mode == Mode::RETAIN) {
    EXPECT_EQ(
        (NextHop{kOldIf, folly::IPAddress{kOldHop}}), setup.retainedNextHop());
  } else {
    EXPECT_FALSE(setup.retainedNextHop());
  }
}

void
expectAcceptedAdd(
    OpenrE2eLab& lab, const char* target, const NextHop& expected) {
  const auto call = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(call) << "FibService did not see an add for " << target;
  EXPECT_EQ("addUnicastRoutes", call->method);
  EXPECT_EQ(kOpenrClient, call->clientId);
  EXPECT_TRUE(call->accepted);
  EXPECT_EQ(std::vector<std::string>{target}, call->acceptedPrefixes);
  ASSERT_EQ(1, call->routes.size());
  EXPECT_EQ(prefixOf(target), *call->routes.front().dest());
  EXPECT_EQ(expected, readNextHop(call->routes.front()));
}

TEST(
    FibFirstSyncVariantsE2ETest,
    FirstWriteSyncOmitsRetainedRouteThenReinstalls) {
  FirstSyncLab setup{Mode::WRITE};
  setup.lab.start();
  const auto first = setup.lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(first) << "FibService did not see the first write-mode sync";
  expectEmptySync(*first, /*accepted=*/true);
  ASSERT_FALSE(setup.retainedNextHop());
  ASSERT_TRUE(setup.lab.awaitAdjacency(kControlPeer, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(setup.lab.awaitAdjacency(kPeer, /*isUp=*/true, kTimeout));

  setup.lab.advertisePrefix(kControlPeer, kControl);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdd(
      setup.lab, kControl, {kControlIf, folly::IPAddress{kControlV6}}));
  ASSERT_FALSE(setup.retainedNextHop());
  setup.lab.advertisePrefix(kPeer, kRetained);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedAdd(
      setup.lab, kRetained, {kPeerIf, folly::IPAddress{kPeerV6}}));
  EXPECT_EQ(
      (NextHop{kPeerIf, folly::IPAddress{kPeerV6}}), setup.retainedNextHop());
  EXPECT_TRUE(setup.lab.awaitProgrammedRoute(kControl, {kControlPeer}, 0ms));
}

CO_TEST(FibFirstSyncVariantsE2ETest, DryRunRetainsPlatformState) {
  co_await verifyDryRun(Mode::RETAIN);
}

CO_TEST(FibFirstSyncVariantsE2ETest, DryRunClearsPlatformStateOnce) {
  co_await verifyDryRun(Mode::CLEAR);
}

CO_TEST(FibFirstSyncVariantsE2ETest, DryRunRetriesRejectedInitialClear) {
  co_await verifyDryRun(Mode::RETRY_CLEAR);
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
