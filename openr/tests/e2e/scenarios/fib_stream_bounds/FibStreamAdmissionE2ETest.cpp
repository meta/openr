/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/init/Init.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>

#include <openr/common/Constants.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/fib_stream_bounds/FibStreamTestUtils.h>

namespace openr::e2e {
namespace {

using namespace fib_stream_test;
using AppError = apache::thrift::TApplicationException;
using NormalReader = folly::coro::AsyncGenerator<thrift::RouteDatabaseDelta&&>;
using DetailReader =
    folly::coro::AsyncGenerator<thrift::RouteDatabaseDeltaDetail&&>;
constexpr std::string_view kRejection{"FIB stream subscriber limit reached"};
constexpr char kBaseline[] = "2001:db8:10::/64";
constexpr char kAtCap[] = "2001:db8:20::/64";
constexpr char kAfterCancel[] = "2001:db8:30::/64";

void
expectLoadShed(const AppError& error, std::string_view observer) {
  EXPECT_EQ(AppError::LOADSHEDDING, error.getType()) << observer;
  EXPECT_NE(
      std::string_view::npos, std::string_view{error.what()}.find(kRejection))
      << observer << ": " << error.what();
}

folly::coro::movable_task<void>
checkSharedLimit(OpenrE2eLab& lab, folly::EventBase& eb) {
  auto healthyClient = connect(eb, lab.controlPort());
  auto holders = connect(eb, lab.controlPort());
  auto contender = connect(eb, lab.controlPort());
  auto active = co_await healthyClient.co_subscribeAndGetFib();
  auto healthyNormal = std::move(active.stream).toAsyncGenerator();
  std::vector<NormalReader> normal;
  std::vector<DetailReader> detail;
  constexpr auto cap = Constants::kFibStreamMaxSubscribers;
  for (std::size_t i = 1; i < cap; ++i) {
    if (i % 2 == 0) {
      auto response = co_await holders.co_subscribeAndGetFib();
      normal.push_back(std::move(response.stream).toAsyncGenerator());
    } else {
      auto response = co_await holders.co_subscribeAndGetFibDetail();
      detail.push_back(std::move(response.stream).toAsyncGenerator());
    }
  }
  auto extraNormal =
      co_await folly::coro::co_awaitTry(contender.co_subscribeAndGetFib());
  CO_ASSERT_TRUE(extraNormal.hasException<AppError>());
  expectLoadShed(
      *extraNormal.exception().get_exception<AppError>(), "extra normal");
  auto extraDetail = co_await folly::coro::co_awaitTry(
      contender.co_subscribeAndGetFibDetail());
  CO_ASSERT_TRUE(extraDetail.hasException<AppError>());
  expectLoadShed(
      *extraDetail.exception().get_exception<AppError>(), "extra detail");

  lab.advertisePrefix(kPeer, kAtCap);
  co_await expectRouteEvent(
      healthyNormal, kAtCap, /*add=*/true, "healthy normal");
  co_await expectRouteEvent(
      detail.back(), kAtCap, /*add=*/true, "detail to cancel");
  detail.pop_back();

  /* Cancellation crosses Rocket asynchronously. Admission is the release gate.
   */
  const auto deadline = Clock::now() + kDeadline;
  apache::thrift::RpcOptions options;
  do {
    auto response = co_await folly::coro::co_awaitTry(
        contender.co_subscribeAndGetFibDetail(options));
    if (response.hasValue()) {
      auto replacement = std::move(response.value().stream).toAsyncGenerator();
      lab.advertisePrefix(kPeer, kAfterCancel);
      co_await expectRouteEvent(
          replacement, kAfterCancel, /*add=*/true, "replacement detail");
      co_await expectRouteEvent(
          healthyNormal, kAfterCancel, /*add=*/true, "healthy normal");
      co_return;
    }
    CO_ASSERT_TRUE(response.hasException<AppError>());
    const auto* error = response.exception().get_exception<AppError>();
    CO_ASSERT_EQ(AppError::LOADSHEDDING, error->getType());
    CO_ASSERT_NE(
        std::string_view::npos,
        std::string_view{error->what()}.find(kRejection));
  } while (Clock::now() < deadline);
  ADD_FAILURE() << "replacement detail did not acquire the freed slot";
}

CO_TEST(FibStreamAdmissionE2ETest, SharesCapAndAdmitsAfterCancel) {
  OpenrE2eLab lab{makeTopology()};
  lab.start();
  lab.advertisePrefix(kPeer, kBaseline);
  CO_ASSERT_TRUE(lab.awaitProgrammedRoute(kBaseline, {kPeer}, kConvergence));
  folly::ScopedEventBaseThread io;
  co_await co_withExecutor(
      io.getEventBase(), checkSharedLimit(lab, *io.getEventBase()));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
