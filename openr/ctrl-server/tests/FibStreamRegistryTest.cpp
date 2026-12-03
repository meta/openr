/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <stdexcept>
#include <thread>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/init/Init.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/TrustedServerException.h>

#include <fb303/ServiceData.h>

#include <openr/ctrl-server/FibStreamRegistry.h>
#include <openr/decision/RouteUpdate.h>

namespace openr {
namespace {
constexpr FibStreamLimits kLimits{2, 100, 2};

CO_TEST(
    FibStreamRegistryTest, InputOverflowFailsBothTypesAndAllowsResubscription) {
  auto registry = std::make_shared<FibStreamRegistry>();
  auto normal = registry->add(1, FibStreamType::NORMAL, kLimits);
  auto detail = registry->add(2, FibStreamType::DETAIL, kLimits);
  registry->failAll(
      folly::make_exception_wrapper<std::runtime_error>("input overflow"));
  auto normalError = co_await folly::coro::co_awaitTry(normal->pop());
  auto detailError = co_await folly::coro::co_awaitTry(detail->pop());
  EXPECT_TRUE(normalError.hasException<std::runtime_error>());
  EXPECT_TRUE(detailError.hasException<std::runtime_error>());
  normal.reset();
  detail.reset();
  auto fresh = registry->add(3, FibStreamType::NORMAL, kLimits);
  DecisionRouteUpdate update;
  update.mplsRoutesToDelete.insert(42);
  registry->fanOut(update, kLimits);
  EXPECT_EQ(
      update.toThrift(),
      std::get<thrift::RouteDatabaseDelta>(co_await fresh->pop()));
}

folly::coro::AsyncGenerator<FibStreamUpdate&&>
stream(std::shared_ptr<FibStreamQueue> queue) {
  while (true) {
    co_yield co_await queue->pop();
  }
}

TEST(FibStreamRegistryTest, ClosedUnstartedStreamsKeepAdmissionUntilDestroyed) {
  auto registry = std::make_shared<FibStreamRegistry>();
  auto first = registry->add(1, FibStreamType::NORMAL, kLimits);
  auto second = registry->add(2, FibStreamType::DETAIL, kLimits);
  auto generator = stream(std::move(first));
  registry->closeAll();
  EXPECT_EQ(0, registry->subscribers(FibStreamType::NORMAL));
  EXPECT_FALSE(registry->waitForStreamsToEnd(std::chrono::milliseconds(0)));
  EXPECT_THROW(
      registry->add(3, FibStreamType::NORMAL, kLimits), std::runtime_error);
  second.reset();
  EXPECT_FALSE(registry->waitForStreamsToEnd(std::chrono::milliseconds(0)));
  generator = {};
  EXPECT_TRUE(registry->waitForStreamsToEnd(std::chrono::milliseconds(0)));
}

TEST(FibStreamRegistryTest, OverflowedQueueKeepsSlotUntilConsumerLeaves) {
  auto registry = std::make_shared<FibStreamRegistry>();
  auto queue =
      registry->add(1, FibStreamType::NORMAL, FibStreamLimits{1, 100, 2});
  EXPECT_TRUE(queue->push(
      std::make_shared<const FibStreamUpdate>(thrift::RouteDatabaseDelta{}),
      101,
      kLimits));
  EXPECT_FALSE(queue->push(
      std::make_shared<const FibStreamUpdate>(thrift::RouteDatabaseDelta{}),
      1,
      kLimits));
  EXPECT_THROW(
      registry->add(2, FibStreamType::DETAIL, FibStreamLimits{1, 100, 2}),
      apache::thrift::TrustedServerException);
  queue.reset();
  EXPECT_NO_THROW(
      registry->add(3, FibStreamType::DETAIL, FibStreamLimits{1, 100, 2}));
}

TEST(FibStreamRegistryTest, ClosedStreamsDisconnectAfterGraceAndKeepAdmission) {
  auto registry = std::make_shared<FibStreamRegistry>();
  const FibStreamLimits limits{2, 100, 2};
  int disconnects{0};
  auto closed = registry->add(
      1, FibStreamType::NORMAL, limits, [&](auto) { ++disconnects; });
  auto healthy = registry->add(
      2, FibStreamType::DETAIL, limits, [&](auto) { ADD_FAILURE(); });
  const auto beforeClose = std::chrono::steady_clock::now();
  closed->close(folly::make_exception_wrapper<std::runtime_error>("overflow"));
  registry->closeExpiredConnections(beforeClose, std::chrono::seconds(5));
  EXPECT_EQ(0, disconnects);
  registry->closeExpiredConnections(
      std::chrono::steady_clock::now() + std::chrono::seconds(5),
      std::chrono::seconds(5));
  EXPECT_EQ(1, disconnects);
  registry->closeExpiredConnections(
      std::chrono::steady_clock::now() + std::chrono::seconds(10),
      std::chrono::seconds(5));
  EXPECT_EQ(1, disconnects);
  EXPECT_EQ(2, registry->openStreams());
  EXPECT_THROW(
      registry->add(3, FibStreamType::NORMAL, limits),
      apache::thrift::TrustedServerException);
  closed.reset();
  EXPECT_NO_THROW(registry->add(3, FibStreamType::NORMAL, limits));
}

CO_TEST(FibStreamRegistryTest, FanOutConvertsBothTypesAndKeepsUpdateOrder) {
  auto registry = std::make_shared<FibStreamRegistry>();
  auto normal = registry->add(1, FibStreamType::NORMAL, kLimits);
  auto detail = registry->add(2, FibStreamType::DETAIL, kLimits);
  for (int32_t label : {1, 2}) {
    DecisionRouteUpdate update;
    update.mplsRoutesToDelete.insert(label);
    registry->fanOut(update, kLimits);
  }
  for (int32_t label : {1, 2}) {
    auto delta = co_await normal->pop();
    auto detailedDelta = co_await detail->pop();
    EXPECT_EQ(
        std::vector<int32_t>{label},
        *std::get<thrift::RouteDatabaseDelta>(delta).mplsRoutesToDelete());
    EXPECT_EQ(
        std::vector<int32_t>{label},
        *std::get<thrift::RouteDatabaseDeltaDetail>(detailedDelta)
             .mplsRoutesToDelete());
  }
  EXPECT_EQ(2, *registry->getSubscriberInfo().front().total_streamed_msgs());
}

CO_TEST(FibStreamRegistryTest, FanOutUpdatesCountersOnlyOnClosure) {
  auto registry = std::make_shared<FibStreamRegistry>();
  const FibStreamLimits limits{2, 1024, 1};
  auto normal = registry->add(1, FibStreamType::NORMAL, limits);
  auto detail = registry->add(2, FibStreamType::DETAIL, limits);
  EXPECT_EQ(1, facebook::fb303::fbData->getCounter("subscribers.fib"));
  EXPECT_EQ(1, facebook::fb303::fbData->getCounter("subscribers.fibDetail"));

  /* A sentinel detects counter writes when no subscriber changes state. */
  facebook::fb303::fbData->setCounter("subscribers.fib", 99);
  facebook::fb303::fbData->setCounter("subscribers.fibDetail", 99);
  DecisionRouteUpdate update;
  update.mplsRoutesToDelete.insert(42);
  registry->fanOut(update, limits);
  EXPECT_EQ(99, facebook::fb303::fbData->getCounter("subscribers.fib"));
  EXPECT_EQ(99, facebook::fb303::fbData->getCounter("subscribers.fibDetail"));
  co_await detail->pop();

  registry->fanOut(update, limits);
  EXPECT_TRUE(normal->isClosed());
  EXPECT_FALSE(detail->isClosed());
  EXPECT_EQ(0, facebook::fb303::fbData->getCounter("subscribers.fib"));
  EXPECT_EQ(1, facebook::fb303::fbData->getCounter("subscribers.fibDetail"));
  EXPECT_EQ(2, registry->openStreams());

  normal.reset();
  EXPECT_EQ(1, registry->openStreams());
  registry->closeAll();
  EXPECT_EQ(0, facebook::fb303::fbData->getCounter("subscribers.fibDetail"));
}

TEST(FibStreamRegistryTest, ConcurrentFanOutAndConsumerDestruction) {
  auto registry = std::make_shared<FibStreamRegistry>();
  const FibStreamLimits limits{1024, 100, 2};
  std::thread consumers([registry, limits] {
    for (int64_t id = 1; id <= 500; ++id) {
      auto queue = registry->add(id, FibStreamType::DETAIL, limits);
      registry->getSubscriberInfo();
    }
  });
  DecisionRouteUpdate update;
  update.mplsRoutesToDelete.insert(42);
  for (size_t i = 0; i < 500; ++i) {
    registry->fanOut(update, limits);
    registry->subscribers(FibStreamType::DETAIL);
  }
  consumers.join();
  EXPECT_EQ(0, registry->subscribers(FibStreamType::DETAIL));
  registry->closeAll();
  EXPECT_TRUE(registry->waitForStreamsToEnd(std::chrono::milliseconds(0)));
}

CO_TEST(FibStreamRegistryTest, QueueOutlivesRegistryAndEndsWaitingPop) {
  auto registry = std::make_shared<FibStreamRegistry>();
  auto queue = registry->add(1, FibStreamType::NORMAL, kLimits);
  registry.reset();
  auto result = co_await folly::coro::co_awaitTry(queue->pop());
  EXPECT_TRUE(result.hasException<std::runtime_error>());
}

} // namespace
} // namespace openr

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
