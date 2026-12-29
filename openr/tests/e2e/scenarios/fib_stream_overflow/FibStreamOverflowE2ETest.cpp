/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cstddef>
#include <string>
#include <utility>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>

#include <openr/common/Constants.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/fib_stream_bounds/FibStreamTestUtils.h>

namespace openr::e2e {
namespace {

using namespace fib_stream_test;
constexpr char kBaseline[] = "2001:db8:10::/64";
constexpr char kProbe[] = "2001:db8:20::/64";
constexpr char kMarker[] = "2001:db8:30::/64";
constexpr char kAfterResubscribe[] = "2001:db8:40::/64";

folly::coro::movable_task<void>
checkOverflow(OpenrE2eLab& lab, folly::EventBase& eb) {
  auto healthyClient = connect(eb, lab.controlPort());
  auto stalledClient = connect(eb, lab.controlPort());
  auto normalReply = co_await healthyClient.co_subscribeAndGetFib();
  auto normal = std::move(normalReply.stream).toAsyncGenerator();
  apache::thrift::RpcOptions noCredit;
  noCredit.setChunkBufferSize(0);
  auto detailReply =
      co_await stalledClient.co_subscribeAndGetFibDetail(noCredit);
  auto stalled = std::move(detailReply.stream).toAsyncGenerator();

  /* The detail delta carries the tag. Each normal delta is small. */
  constexpr std::size_t tagBytes = 1U << 20;
  constexpr auto adds = Constants::kFibStreamQueueMaxBytes / tagBytes + 1;
  static_assert(2 * adds + 1 < Constants::kFibStreamQueueMaxMessages);
  PrefixOptions options;
  options.tags = {std::string(tagBytes, 'f')};
  for (std::size_t i = 0; i < adds; ++i) {
    lab.advertisePrefix(kPeer, kProbe, options);
    co_await expectRouteEvent(normal, kProbe, /*add=*/true, "healthy normal");
    lab.withdrawPrefix(kPeer, kProbe);
    co_await expectRouteEvent(normal, kProbe, /*add=*/false, "healthy normal");
  }
  lab.advertisePrefix(kPeer, kMarker);
  co_await expectRouteEvent(normal, kMarker, /*add=*/true, "healthy normal");

  auto terminal = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(stalled.next(), kDeadline));
  CO_ASSERT_TRUE(terminal.hasException()) << "zero-credit detail";
  const auto error = terminal.exception().what().toStdString();
  CO_ASSERT_NE(std::string::npos, error.find("FIB stream queue limit exceeded"))
      << "zero-credit detail: " << error;
  EXPECT_EQ(kDut, co_await stalledClient.co_getMyNodeName());
  auto resumed = co_await stalledClient.co_subscribeAndGetFibDetail();
  const auto& routes = *resumed.response.unicastRoutes();
  for (const auto* cidr : {kBaseline, kMarker}) {
    const auto found = std::ranges::find_if(routes, [&](const auto& route) {
      return *unicast(route).dest() == prefix(cidr);
    });
    CO_ASSERT_NE(routes.end(), found) << "replacement detail: " << cidr;
    expectNextHop(unicast(*found), "replacement detail snapshot");
  }
  EXPECT_TRUE(std::ranges::none_of(routes, [&](const auto& route) {
    return *unicast(route).dest() == prefix(kProbe);
  })) << "replacement detail snapshot retained withdrawn probe";
  auto replacement = std::move(resumed.stream).toAsyncGenerator();
  lab.advertisePrefix(kPeer, kAfterResubscribe);
  co_await expectRouteEvent(
      replacement, kAfterResubscribe, /*add=*/true, "replacement detail");
  co_await expectRouteEvent(
      normal, kAfterResubscribe, /*add=*/true, "healthy normal");
}

CO_TEST(FibStreamOverflowE2ETest, ZeroCreditOverflowIsolatedToOneSubscriber) {
  OpenrE2eLab lab{makeTopology()};
  lab.start();
  lab.advertisePrefix(kPeer, kBaseline);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kBaseline, {kPeer}, kConvergence));
  folly::ScopedEventBaseThread io;
  co_await co_withExecutor(
      io.getEventBase(), checkOverflow(lab, *io.getEventBase()));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
