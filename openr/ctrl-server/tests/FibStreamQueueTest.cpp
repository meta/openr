/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <stdexcept>

#include <folly/CancellationToken.h>
#include <folly/coro/Collect.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/WithCancellation.h>
#include <folly/init/Init.h>
#include <gtest/gtest.h>

#include <openr/ctrl-server/FibStreamQueue.h>

namespace openr {
namespace {
constexpr FibStreamLimits kLimits{2, 100, 2};

class FibStreamQueueTest : public testing::TestWithParam<FibStreamType> {
 protected:
  std::shared_ptr<const FibStreamUpdate>
  message(int32_t label = 1) {
    if (GetParam() == FibStreamType::NORMAL) {
      thrift::RouteDatabaseDelta delta;
      delta.mplsRoutesToDelete() = {label};
      return std::make_shared<const FibStreamUpdate>(std::move(delta));
    }
    thrift::RouteDatabaseDeltaDetail delta;
    delta.mplsRoutesToDelete() = {label};
    return std::make_shared<const FibStreamUpdate>(std::move(delta));
  }
};

CO_TEST_P(FibStreamQueueTest, QueuePreservesOrderAndExactByteBoundary) {
  FibStreamQueue queue(1, GetParam());
  auto first = message();
  auto second = message(2);
  EXPECT_TRUE(queue.push(first, 40, kLimits));
  EXPECT_TRUE(queue.push(second, 60, kLimits));
  EXPECT_EQ(100, queue.queuedBytes());
  EXPECT_EQ(*first, co_await queue.pop());
  EXPECT_EQ(60, queue.queuedBytes());
  EXPECT_EQ(*second, co_await queue.pop());
  EXPECT_EQ(0, queue.queuedBytes());
  EXPECT_EQ(2, *queue.getSubscriberInfo().total_streamed_msgs());
}

CO_TEST_P(FibStreamQueueTest, OverflowDropsBacklogAndFailsStream) {
  FibStreamQueue queue(1, GetParam());
  EXPECT_TRUE(queue.push(message(), 100, kLimits));
  EXPECT_FALSE(queue.push(message(), 1, kLimits));
  EXPECT_TRUE(queue.isClosed());
  EXPECT_EQ(0, queue.queuedBytes());
  EXPECT_FALSE(queue.push(message(), 0, kLimits));
  auto result = co_await folly::coro::co_awaitTry(queue.pop());
  EXPECT_TRUE(result.hasException<std::runtime_error>());
}

CO_TEST_P(FibStreamQueueTest, OversizedMessageFitsAloneAndTinyFloodIsBounded) {
  FibStreamQueue oversized(1, GetParam());
  auto large = message();
  CO_ASSERT_TRUE(oversized.push(large, 101, kLimits));
  EXPECT_EQ(*large, co_await oversized.pop());
  CO_ASSERT_TRUE(oversized.push(large, 101, kLimits));
  EXPECT_FALSE(oversized.push(message(), 0, kLimits));
  EXPECT_EQ(0, oversized.queuedBytes());
  FibStreamQueue tiny(2, GetParam());
  EXPECT_TRUE(tiny.push(message(), 0, kLimits));
  EXPECT_TRUE(tiny.push(message(), 0, kLimits));
  EXPECT_FALSE(tiny.push(message(), 0, kLimits));
  EXPECT_TRUE(tiny.isClosed());
}

CO_TEST_P(FibStreamQueueTest, CloseAndCancellationWakeWaitingConsumer) {
  FibStreamQueue queue(1, GetParam());
  auto closed = co_await folly::coro::co_awaitTry(
      folly::coro::collectAll(
          queue.pop(), [&]() -> folly::coro::movable_task<void> {
            queue.close(
                folly::make_exception_wrapper<std::runtime_error>("stopped"));
            co_return;
          }()));
  EXPECT_TRUE(closed.hasException<std::runtime_error>());

  FibStreamQueue cancelled(2, GetParam());
  folly::CancellationSource cancel;
  auto result = co_await folly::coro::co_awaitTry(
      folly::coro::collectAll(
          folly::coro::co_withCancellation(cancel.getToken(), cancelled.pop()),
          [&]() -> folly::coro::movable_task<void> {
            cancel.requestCancellation();
            co_return;
          }()));
  EXPECT_TRUE(result.hasException<folly::OperationCancelled>());
}

INSTANTIATE_TEST_SUITE_P(
    BothStreamTypes,
    FibStreamQueueTest,
    testing::Values(FibStreamType::NORMAL, FibStreamType::DETAIL));

} // namespace
} // namespace openr

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
