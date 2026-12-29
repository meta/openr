/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <gtest/gtest.h>

#include <chrono>

#include <folly/executors/ManualExecutor.h>
#include <folly/fibers/EventBaseLoopController.h>
#include <folly/fibers/FiberManager.h>
#include <folly/fibers/FiberManagerMap.h>
#include <folly/io/async/EventBase.h>

#include <openr/messaging/Queue.h>

using namespace openr::messaging;

TEST(QueueTest, BoundedFifoPreservesOrderAndReleasesByteBudget) {
  RWQueue<std::string> queue(
      "bounded",
      QueueLimits<std::string>{2, 5, [](const auto& v) { return v.size(); }});
  EXPECT_TRUE(queue.push("ab"));
  EXPECT_TRUE(queue.push("cde"));
  EXPECT_EQ("ab", queue.get().value());
  EXPECT_TRUE(queue.push("fg"));
  EXPECT_EQ("cde", queue.get().value());
  EXPECT_EQ("fg", queue.get().value());
  EXPECT_FALSE(queue.getError().has_value());
}

TEST(QueueTest, BoundedFifoOverflowIsTerminalAndDiscardsBacklog) {
  for (const auto& limits :
       {QueueLimits<std::string>{2, 5, [](const auto& v) { return v.size(); }},
        QueueLimits<std::string>{
            1, 100, [](const auto& v) { return v.size(); }}}) {
    RWQueue<std::string> queue("bounded", limits);
    EXPECT_TRUE(queue.push("abc"));
    EXPECT_FALSE(queue.push("def"));
    EXPECT_EQ(0, queue.size());
    EXPECT_EQ(QueueError::QUEUE_OVERFLOW, queue.get().error());
    EXPECT_FALSE(queue.push("x"));
    queue.close();
    EXPECT_EQ(QueueError::QUEUE_OVERFLOW, queue.get().error());
  }
}

TEST(QueueTest, OversizedUpdateIsDeliveredToWaitingReader) {
  auto queue = std::make_shared<RWQueue<std::string>>(
      "bounded",
      QueueLimits<std::string>{2, 5, [](const auto& v) { return v.size(); }});
  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);
  manager.addTask([&]() { EXPECT_EQ("abcdef", queue->get().value()); });
  manager.addTask([&]() { EXPECT_TRUE(queue->push("abcdef")); });
  evb.loop();
  EXPECT_EQ(0, queue->size());
}

TEST(QueueTest, OversizedUpdateFitsAloneButCannotAccumulateBacklog) {
  RWQueue<std::string> queue(
      "bounded",
      QueueLimits<std::string>{2, 5, [](const auto& v) { return v.size(); }});
  ASSERT_TRUE(queue.push("abcdef"));
  EXPECT_EQ("abcdef", queue.get().value());
  ASSERT_TRUE(queue.push("abcdef"));
  EXPECT_FALSE(queue.push("x"));
  EXPECT_EQ(QueueError::QUEUE_OVERFLOW, queue.get().error());
  EXPECT_EQ(0, queue.size());
}

namespace {

struct StateUpdate {
  std::string key;
  int value;
  bool barrier{false};

  bool
  operator==(const StateUpdate& other) const {
    return key == other.key && value == other.value && barrier == other.barrier;
  }
};

StateSuppressionKey
getStateSuppressionKey(const StateUpdate& update) {
  return StateSuppressionKey{
      update.key,
      update.barrier ? StateSuppressionAction::KEY_BARRIER
                     : StateSuppressionAction::REPLACE_PENDING};
}

StateSuppressionPolicy<StateUpdate>
getStateSuppressionPolicy(const size_t activationThreshold = 0) {
  return StateSuppressionPolicy<StateUpdate>{
      getStateSuppressionKey, activationThreshold};
}

StateSuppressionKey
getCoalescingSuppressionKey(const StateUpdate& update) {
  return StateSuppressionKey{
      update.key,
      update.barrier ? StateSuppressionAction::KEY_BARRIER
                     : StateSuppressionAction::MERGE_PENDING};
}

void
mergeStateUpdateIntoPending(StateUpdate& pending, StateUpdate& incoming) {
  pending.value += incoming.value;
}

StateSuppressionPolicy<StateUpdate>
getCoalescingSuppressionPolicy() {
  return StateSuppressionPolicy<StateUpdate>{
      getCoalescingSuppressionKey,
      0 /* activationThreshold */,
      mergeStateUpdateIntoPending};
}

StateSuppressionKey
getResettingSuppressionKey(const StateUpdate& update) {
  if (update.key == "drop") {
    return StateSuppressionKey{update.key, StateSuppressionAction::DROP};
  }
  if (update.key == "add") {
    return StateSuppressionKey{update.key, StateSuppressionAction::PURGEABLE};
  }
  if (update.barrier) {
    return StateSuppressionKey{update.key, StateSuppressionAction::KEY_BARRIER};
  }
  return StateSuppressionKey{
      update.key, StateSuppressionAction::MERGE_PENDING_AND_PURGE};
}

StateSuppressionPolicy<StateUpdate>
getResettingSuppressionPolicy() {
  return StateSuppressionPolicy<StateUpdate>{
      getResettingSuppressionKey,
      0 /* activationThreshold */,
      mergeStateUpdateIntoPending};
}

/*
 * Manual clock for deterministic dwell-time tests: the queue reads time
 * through this instead of the wall clock, so assertions are exact and need
 * no sleeps. Function-local storage keeps mutable state out of globals.
 */
std::chrono::steady_clock::time_point&
manualNowStorage() {
  static auto now = std::chrono::steady_clock::now();
  return now;
}

std::chrono::steady_clock::time_point
manualNow() {
  return manualNowStorage();
}

void
setManualNow(std::chrono::steady_clock::time_point t) {
  manualNowStorage() = t;
}

} // namespace

TEST(RWQueueTest, SizeAndReaders) {
  RWQueue<int> q;

  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());

  q.push(1);
  q.push(2);

  EXPECT_EQ(2, q.size());
  EXPECT_EQ(0, q.numPendingReads());
  EXPECT_EQ(2, q.numWrites());
  EXPECT_EQ(0, q.numReads());

  EXPECT_EQ(1, q.get().value());
  EXPECT_EQ(2, q.get().value());

  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());
  EXPECT_EQ(2, q.numWrites());
  EXPECT_EQ(2, q.numReads());

  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);
  manager.addTask([&q]() mutable { EXPECT_EQ(1, q.get().value()); });
  manager.addTask([&q]() mutable { EXPECT_EQ(2, q.get().value()); });

  evb.loopOnce();
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(2, q.numPendingReads());
  EXPECT_EQ(2, q.numWrites());
  EXPECT_EQ(2, q.numReads());

  q.push(1);
  q.push(2);
  evb.loopOnce();
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());
  EXPECT_EQ(4, q.numWrites());
  EXPECT_EQ(4, q.numReads());
}

TEST(RWQueueTest, DataTypes) {
  // class with const field
  class A {
   public:
    const std::string a;
    explicit A(std::string&& a) : a(std::move(a)) {}
  };

  {
    RWQueue<A> q;
    q.push(A("a"));
    EXPECT_EQ(1, q.size());
    EXPECT_EQ("a", q.get().value().a);
  }

  // class with shared_ptr<const A>
  class B {
   public:
    std::shared_ptr<const A> aPtr;
    explicit B(std::shared_ptr<const A> a) : aPtr(a) {}
  };

  {
    RWQueue<B> q;
    auto aPtr = std::make_shared<A>("a");
    q.push(B(aPtr));
    EXPECT_EQ(1, q.size());
    EXPECT_EQ("a", q.get().value().aPtr->a);
  }
}

TEST(RWQueueTest, OrderedPushGet) {
  RWQueue<std::string> q;

  q.push(std::string("one"));
  q.push(std::string("two"));
  q.push(std::string("three"));

  EXPECT_EQ(3, q.size());
  EXPECT_EQ("one", q.get().value());
  EXPECT_EQ(2, q.size());
  EXPECT_EQ("two", q.get().value());
  EXPECT_EQ(1, q.size());
  EXPECT_EQ("three", q.get().value());
  EXPECT_EQ(0, q.size());
}

TEST(RWQueueTest, ClosedPendingReads) {
  RWQueue<int> q;

  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);
  manager.addTask([&q]() mutable {
    EXPECT_FALSE(q.isClosed());
    auto x = q.get(); // Perform read
    EXPECT_TRUE(q.isClosed());
    EXPECT_TRUE(x.hasError());
    EXPECT_EQ(x.error(), QueueError::QUEUE_CLOSED);
  });

  evb.loopOnce(); // Fiber should get stuck at the read
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(1, q.numPendingReads());

  q.close();
  evb.loopOnce();
  EXPECT_TRUE(q.isClosed());
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());
  EXPECT_EQ(q.get().error(), QueueError::QUEUE_CLOSED);
}

TEST(RWQueueTest, ClosedPendingData) {
  RWQueue<int> q;

  q.push(1);
  q.push(2);
  EXPECT_EQ(2, q.size());
  EXPECT_EQ(0, q.numPendingReads());

  q.close();
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());
}

TEST(RWQueueTest, ClosedReads) {
  RWQueue<double> q;
  q.close();
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());

  EXPECT_EQ(q.get().error(), QueueError::QUEUE_CLOSED);

  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads()); // Request doesn't gets queued in
}

TEST(RWQueueTest, MultipleReadersWriters) {
  const size_t kNumReaders{16};
  const size_t kNumWriters{16};
  const size_t kCountPerWriter{128};
  RWQueue<size_t> q;
  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);

  // Add reader task
  std::atomic<size_t> totalReads{0};
  for (size_t i = 0; i < kNumReaders; ++i) {
    manager.addTask([&q, &totalReads, i]() {
      size_t numReads{0};
      while (true) {
        VLOG(1) << "Reader" << i << " attempting a read";
        auto maybeNum = q.get();
        if (maybeNum.hasError()) {
          EXPECT_EQ(QueueError::QUEUE_CLOSED, maybeNum.error());
          LOG(INFO) << "Reader" << i << " received queue closed error.";
          break;
        }
        VLOG(1) << "Reader" << i << " got " << maybeNum.value();
        ++numReads;
        ++totalReads;
        if (totalReads == kNumWriters * kCountPerWriter) {
          LOG(INFO) << "Closing queue";
          q.close();
        }
      }
      LOG(INFO) << "Reader" << i << " read " << numReads << " messages.";
    });
  }

  // Add writer task
  std::atomic<size_t> totalWrites{0};
  for (size_t i = 0; i < kNumWriters; ++i) {
    manager.addTask([&q, &totalWrites, i]() {
      for (size_t j = 0; j < kCountPerWriter; ++j) {
        const size_t num = i * kCountPerWriter + j;
        VLOG(1) << "Writer" << i << " sending " << num;
        q.push(num);
        ++totalWrites;
      }
      LOG(INFO) << "Writer" << i << " finished pushing " << kCountPerWriter
                << " messages.";
    });
  }

  evb.loop();
  EXPECT_EQ(totalWrites, q.numWrites());
  EXPECT_EQ(totalReads, q.numReads());
}

TEST(RWQueueTest, MultiThreadTest) {
  const size_t kNumReaders{16};
  const size_t kNumWriters{16};
  const size_t kCountPerWriter{8192};
  ASSERT_EQ(kNumReaders, kNumWriters);
  RWQueue<size_t> q;
  std::vector<std::unique_ptr<folly::EventBase>> evbs;

  // Add reader task
  std::atomic<size_t> totalReads{0};
  for (size_t i = 0; i < kNumReaders; ++i) {
    evbs.emplace_back(std::make_unique<folly::EventBase>());
    folly::fibers::getFiberManager(*evbs.back())
        .addTask([&q, &totalReads, i]() {
          size_t numReads{0};
          while (true) {
            VLOG(1) << "Reader" << i << " attempting a read";
            auto maybeNum = q.get();
            if (maybeNum.hasError()) {
              EXPECT_EQ(QueueError::QUEUE_CLOSED, maybeNum.error());
              LOG(INFO) << "Reader" << i << " received queue closed error.";
              break;
            }
            VLOG(1) << "Reader" << i << " got " << maybeNum.value();
            ++numReads;
            ++totalReads;
            if (totalReads == kNumWriters * kCountPerWriter) {
              LOG(INFO) << "Closing queue";
              q.close();
            }
          }
          EXPECT_LE(1, numReads);
          LOG(INFO) << "Reader" << i << " read " << numReads << " messages.";
        });
  }

  // Add writer task
  for (size_t i = 0; i < kNumWriters; ++i) {
    evbs.emplace_back(std::make_unique<folly::EventBase>());
    folly::fibers::getFiberManager(*evbs.back()).addTask([&q, i]() {
      for (size_t j = 0; j < kCountPerWriter; ++j) {
        const size_t num = i * kCountPerWriter + j;
        VLOG(1) << "Writer" << i << " sending " << num;
        q.push(num);
      }
      LOG(INFO) << "Writer" << i << " finished pushing " << kCountPerWriter
                << " messages.";
    });
  }

  std::vector<std::thread> evbThreads;
  for (auto& evb : evbs) {
    evbThreads.emplace_back([evbPtr = evb.get()]() { evbPtr->loop(); });
  }
  for (auto& evbThread : evbThreads) {
    evbThread.join();
  }

  EXPECT_EQ(kNumWriters * kCountPerWriter, totalReads);
}

#if FOLLY_HAS_COROUTINES
TEST(RWQueueTest, CoroTest) {
  const size_t kNumReaders{16};
  const size_t kNumWriters{16};
  const size_t kCountPerWriter{8192};
  ASSERT_EQ(kNumReaders, kNumWriters);
  std::atomic<size_t> totalReads{0};

  auto readerCoro = [&totalReads](
                        size_t readerId,
                        RWQueue<int>& q,
                        size_t count) -> folly::coro::movable_task<void> {
    int numReads = 0;
    while (true) {
      try {
        auto item = co_await q.getCoro();
        if (item.hasError()) {
          LOG(INFO) << "Reader" << readerId << " terminating.";
          break;
        }
        ++numReads;
        ++totalReads;
        VLOG(1) << "Reader" << readerId << " received " << item.value();
        if (totalReads == kNumWriters * kCountPerWriter) {
          LOG(INFO) << "Closing queue";
          q.close();
        }
      } catch (std::exception const& e) {
        LOG(FATAL) << folly::exceptionStr(e);
      }
    }
    LOG(INFO) << "Reader" << readerId << " done. Received " << numReads
              << " items";
    EXPECT_LE(1, numReads); // Should read atleast one item
    co_return;
  };

  std::atomic<size_t> totalWrites{0};
  auto writerCoro = [&totalWrites](
                        size_t writerId,
                        RWQueue<int>& q,
                        size_t count) -> folly::coro::movable_task<void> {
    for (size_t i = 0; i < count; ++i) {
      q.push(static_cast<int>(i));
      ++totalWrites;
      // VLOG(1) << "Writer " << writerId << " sending " << i;
    }
    LOG(INFO) << "Writer" << writerId << " done. Sent " << count << " items";
    co_return;
  };

  RWQueue<int> q;
  folly::ManualExecutor executor;
  for (size_t i = 0; i < kNumReaders; ++i) {
    co_withExecutor(&executor, readerCoro(i, q, kCountPerWriter)).start();
  }
  for (size_t i = 0; i < kNumWriters; ++i) {
    co_withExecutor(&executor, writerCoro(i, q, kCountPerWriter)).start();
  }

  executor.drain();
  EXPECT_EQ(kNumWriters * kCountPerWriter, totalReads);
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(0, q.numPendingReads());
  EXPECT_EQ(totalWrites, q.numWrites());
  EXPECT_EQ(totalReads, q.numReads());
}
#endif

TEST(RQueueTest, ReadTest) {
  auto rwq = std::make_shared<RWQueue<int>>();
  RQueue<int> rq(rwq);

  rwq->push(1);
  rwq->push(2);

  EXPECT_EQ(1, rq.get().value());
  EXPECT_EQ(2, rq.get().value());

#if FOLLY_HAS_COROUTINES
  auto coroRead = [](RQueue<int>& rq,
                     int expected) -> folly::coro::movable_task<void> {
    LOG(INFO) << "Performing coro read";
    auto item = co_await rq.getCoro();
    EXPECT_EQ(expected, item.value());
    LOG(INFO) << "Coro read successful";
  };

  folly::ManualExecutor executor;
  co_withExecutor(&executor, coroRead(rq, 5)).start();
  executor.drive();
  EXPECT_EQ(1, rwq->numPendingReads());
  EXPECT_EQ(0, rwq->size());

  LOG(INFO) << "Unblocking coro read";
  rwq->push(5);
  executor.drive();
  EXPECT_EQ(0, rwq->numPendingReads());
  EXPECT_EQ(0, rwq->size());
#endif
}

TEST(RWQueueTest, PushTimeCoalescing) {
  // Coalescer sums the incoming value into the pending tail element.
  RWQueue<int> q("coalescing", [](int& existing, int& incoming) {
    existing += incoming;
    return true;
  });

  q.push(1); // empty queue -> appended (coalescer only runs when non-empty)
  q.push(2); // -> merged into tail
  q.push(3); // -> merged into tail
  EXPECT_EQ(1, q.size()); // all collapsed into a single pending element
  EXPECT_EQ(6, q.get().value());
  EXPECT_EQ(0, q.size());
}

TEST(RWQueueTest, CoalescingReturnFalseAppends) {
  /*
   * Coalesce only positive increments; a non-positive value starts a new
   * element (coalescer returns false -> append).
   */
  RWQueue<int> q("coalescing", [](int& existing, int& incoming) {
    if (incoming > 0) {
      existing += incoming;
      return true;
    }
    return false;
  });

  q.push(1);
  q.push(2); // merged -> 3
  q.push(-5); // not coalesced -> new tail element
  q.push(4); // merged into tail -> -1
  EXPECT_EQ(2, q.size());
  EXPECT_EQ(3, q.get().value());
  EXPECT_EQ(-1, q.get().value());
}

TEST(RWQueueTest, NoCoalescerIsPlainAppend) {
  RWQueue<int> q; // no coalescer -> normal append behavior
  q.push(1);
  q.push(2);
  EXPECT_EQ(2, q.size());
  EXPECT_EQ(1, q.get().value());
  EXPECT_EQ(2, q.get().value());
}

TEST(RWQueueTest, KeyedStateSuppression) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"b", 1});
  q.push(StateUpdate{"a", 2});
  q.push(StateUpdate{"c", 1});
  q.push(StateUpdate{"b", 2});

  EXPECT_EQ(3, q.size());
  auto stats = q.getStats();
  EXPECT_EQ(5, stats.writes);
  EXPECT_EQ(0, stats.reads);
  EXPECT_EQ(3, stats.size);
  EXPECT_EQ((StateUpdate{"a", 2}), q.get().value());
  auto statsAfterRead = q.getStats();
  EXPECT_EQ(1, statsAfterRead.reads);
  EXPECT_EQ(2, statsAfterRead.size);
  EXPECT_EQ((StateUpdate{"c", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"b", 2}), q.get().value());
}

TEST(RWQueueTest, ReplacePendingDoesNotInvokeMergeCallback) {
  bool mergeCalled{false};
  RWQueue<StateUpdate> q(
      "state-replacement",
      StateSuppressionPolicy<StateUpdate>{
          getStateSuppressionKey,
          0 /* activationThreshold */,
          [&mergeCalled](StateUpdate&, StateUpdate&) { mergeCalled = true; }});

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"a", 2});

  EXPECT_FALSE(mergeCalled);
  ASSERT_EQ(1, q.size());
  EXPECT_EQ((StateUpdate{"a", 2}), q.get().value());
}

TEST(RWQueueTest, KeyedStateSuppressionBarrier) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"a", 2, true});
  q.push(StateUpdate{"a", 3});
  q.push(StateUpdate{"a", 4});

  EXPECT_EQ(3, q.size());
  EXPECT_EQ((StateUpdate{"a", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 2, true}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 4}), q.get().value());
}

TEST(RWQueueTest, MergePendingFoldsRatherThanDiscards) {
  RWQueue<StateUpdate> q("state-coalescing", getCoalescingSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"b", 10});
  q.push(StateUpdate{"a", 2});
  q.push(StateUpdate{"c", 100});
  q.push(StateUpdate{"b", 20});

  EXPECT_EQ(3, q.size());
  /*
   * a=1 folds into a=2 and the survivor moves to the tail, then b does the
   * same -- leaving the same survivor order REPLACE_PENDING produces for this
   * sequence (see KeyedStateSuppression), but with the values summed rather
   * than the older ones dropped.
   */
  EXPECT_EQ((StateUpdate{"a", 3}), q.get().value());
  EXPECT_EQ((StateUpdate{"c", 100}), q.get().value());
  EXPECT_EQ((StateUpdate{"b", 30}), q.get().value());
}

TEST(RWQueueTest, MergePendingAndPurgeDropsPurgeableValues) {
  RWQueue<StateUpdate> q("state-reset", getResettingSuppressionPolicy());

  q.push(StateUpdate{"withdraw", 1});
  q.push(StateUpdate{"add", 10});
  q.push(StateUpdate{"add", 20});
  q.push(StateUpdate{"withdraw", 2});

  ASSERT_EQ(1, q.size());
  EXPECT_EQ((StateUpdate{"withdraw", 3}), q.get().value());
}

TEST(RWQueueTest, MergePendingAndPurgePreservesBarriers) {
  RWQueue<StateUpdate> q("state-reset", getResettingSuppressionPolicy());

  q.push(StateUpdate{"withdraw", 1});
  q.push(StateUpdate{"add", 10});
  q.push(StateUpdate{"", 100, true});
  q.push(StateUpdate{"add", 20});
  q.push(StateUpdate{"withdraw", 2});

  ASSERT_EQ(3, q.size());
  EXPECT_EQ((StateUpdate{"withdraw", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"", 100, true}), q.get().value());
  EXPECT_EQ((StateUpdate{"withdraw", 2}), q.get().value());
}

TEST(RWQueueTest, DropSuppressesPendingAndImmediateDelivery) {
  RWQueue<StateUpdate> q("state-reset", getResettingSuppressionPolicy());

  q.push(StateUpdate{"drop", 1});
  EXPECT_EQ(0, q.size());

  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);
  manager.addTask(
      [&q]() { EXPECT_EQ((StateUpdate{"withdraw", 2}), q.get().value()); });
  evb.loopOnce();
  ASSERT_EQ(1, q.numPendingReads());

  q.push(StateUpdate{"drop", 3});
  EXPECT_EQ(1, q.numPendingReads());
  q.push(StateUpdate{"withdraw", 2});
  evb.loopOnce();
  EXPECT_EQ(0, q.numPendingReads());
}

TEST(RWQueueTest, EmptyKeyBarrierClearsAllSuppressionHistory) {
  RWQueue<StateUpdate> q("state-coalescing", getCoalescingSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"b", 10});
  q.push(StateUpdate{"", 0, true});
  q.push(StateUpdate{"a", 2});
  q.push(StateUpdate{"b", 20});
  q.push(StateUpdate{"a", 4});

  ASSERT_EQ(5, q.size());
  EXPECT_EQ((StateUpdate{"a", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"b", 10}), q.get().value());
  EXPECT_EQ((StateUpdate{"", 0, true}), q.get().value());
  EXPECT_EQ((StateUpdate{"b", 20}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 6}), q.get().value());
}

/*
 * A barrier sharing a key DOES block that key, which is the pre-existing
 * KEY_BARRIER contract.
 */
TEST(RWQueueTest, SharedKeyBarrierBlocksThatKey) {
  RWQueue<StateUpdate> q("state-coalescing", getCoalescingSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"a", 0, true});
  q.push(StateUpdate{"a", 2});
  q.push(StateUpdate{"a", 4});

  EXPECT_EQ(3, q.size());
  EXPECT_EQ((StateUpdate{"a", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 0, true}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 6}), q.get().value());
}

/*
 * A merged node is indexed like a replaced one, so popping it must drop its
 * index entry -- otherwise the next push for that key merges into a freed
 * list node.
 */
TEST(RWQueueTest, MergePendingIndexIsClearedOnPop) {
  RWQueue<StateUpdate> q("state-coalescing", getCoalescingSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"a", 2});
  ASSERT_EQ(1, q.size());
  EXPECT_EQ((StateUpdate{"a", 3}), q.get().value());
  ASSERT_EQ(0, q.size());

  q.push(StateUpdate{"a", 5});
  EXPECT_EQ(1, q.size());
  EXPECT_EQ((StateUpdate{"a", 5}), q.get().value());
}

TEST(RWQueueTest, KeyedStateSuppressionCloseWithPendingState) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"b", 1});
  q.push(StateUpdate{"a", 2});
  ASSERT_EQ(2, q.size());

  q.close();
  EXPECT_EQ(0, q.size());
  EXPECT_EQ(QueueError::QUEUE_CLOSED, q.get().error());
}

TEST(RWQueueTest, KeyedStateSuppressionWithBlockedReader) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());
  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);

  manager.addTask(
      [&q]() { EXPECT_EQ((StateUpdate{"a", 1}), q.get().value()); });
  evb.loopOnce();
  ASSERT_EQ(1, q.numPendingReads());

  q.push(StateUpdate{"a", 1});
  evb.loopOnce();
  EXPECT_EQ(0, q.numPendingReads());
  EXPECT_EQ(0, q.size());

  q.push(StateUpdate{"a", 2});
  q.push(StateUpdate{"a", 3});
  EXPECT_EQ(1, q.size());
  EXPECT_EQ((StateUpdate{"a", 3}), q.get().value());
}

TEST(RWQueueTest, KeyedStateSuppressionConcurrentProducersAndConsumer) {
  constexpr size_t kNumProducers{8};
  constexpr int kUpdatesPerProducer{8192};
  constexpr int kBarrierInterval{257};
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());

  std::vector<int> lastSeen(kNumProducers, -1);
  bool orderPreserved{true};
  std::thread consumer([&]() {
    size_t terminalBarriers{0};
    while (terminalBarriers < kNumProducers) {
      auto update = q.get().value();
      const auto producer = static_cast<size_t>(update.key.front() - 'a');
      if (update.barrier && update.value == kUpdatesPerProducer) {
        orderPreserved &= lastSeen.at(producer) == kUpdatesPerProducer - 1;
        ++terminalBarriers;
        continue;
      }
      orderPreserved &= update.value > lastSeen.at(producer);
      lastSeen.at(producer) = update.value;
    }
  });

  std::vector<std::thread> producers;
  producers.reserve(kNumProducers);
  for (size_t producer = 0; producer < kNumProducers; ++producer) {
    producers.emplace_back([&, producer]() {
      const std::string key(1, static_cast<char>('a' + producer));
      for (int value = 0; value < kUpdatesPerProducer; ++value) {
        q.push(StateUpdate{key, value, (value + 1) % kBarrierInterval == 0});
      }
      q.push(StateUpdate{key, kUpdatesPerProducer, true});
    });
  }

  for (auto& producer : producers) {
    producer.join();
  }
  consumer.join();

  EXPECT_TRUE(orderPreserved);
  EXPECT_EQ(std::vector<int>(kNumProducers, kUpdatesPerProducer - 1), lastSeen);
  EXPECT_EQ(kNumProducers * (kUpdatesPerProducer + 1), q.numWrites());
  EXPECT_EQ(0, q.size());
}

TEST(RWQueueTest, KeyedStateSuppressionActivatesAboveThreshold) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy(3));

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"b", 1});
  q.push(StateUpdate{"a", 2});

  EXPECT_EQ(3, q.size());

  q.push(StateUpdate{"c", 1});

  EXPECT_EQ(3, q.size());
  EXPECT_EQ((StateUpdate{"b", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 2}), q.get().value());
  EXPECT_EQ((StateUpdate{"c", 1}), q.get().value());
}

TEST(RWQueueTest, KeyedStateSuppressionPreservesBarriersAtActivation) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy(4));

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"a", 2, true});
  q.push(StateUpdate{"a", 3});
  q.push(StateUpdate{"a", 4});
  q.push(StateUpdate{"b", 1});

  EXPECT_EQ(4, q.size());
  EXPECT_EQ((StateUpdate{"a", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 2, true}), q.get().value());
  EXPECT_EQ((StateUpdate{"a", 4}), q.get().value());
  EXPECT_EQ((StateUpdate{"b", 1}), q.get().value());
}

TEST(RWQueueTest, KeyedStateSuppressionReturnsToFifoAfterDrain) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy(2));

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"a", 2});
  q.push(StateUpdate{"b", 1});
  EXPECT_EQ((StateUpdate{"a", 2}), q.get().value());
  EXPECT_EQ((StateUpdate{"b", 1}), q.get().value());

  q.push(StateUpdate{"c", 1});
  q.push(StateUpdate{"c", 2});

  EXPECT_EQ(2, q.size());
  EXPECT_EQ((StateUpdate{"c", 1}), q.get().value());
  EXPECT_EQ((StateUpdate{"c", 2}), q.get().value());
}

TEST(RWQueueTest, GetStatsReturnsQueueId) {
  RWQueue<int> named("my-queue");
  EXPECT_EQ("my-queue", named.getStats().queueId);

  RWQueue<int> unnamed;
  EXPECT_TRUE(unnamed.getStats().queueId.empty());
}

TEST(RWQueueTest, QueuedTimeReflectsDelay) {
  RWQueue<int> q;
  q.setNowFn(manualNow);

  const auto t0 = std::chrono::steady_clock::now();
  setManualNow(t0);
  q.push(1);
  setManualNow(t0 + std::chrono::milliseconds(50));
  EXPECT_EQ(1, q.get().value());

  auto stats = q.getStats();
  EXPECT_EQ(1, stats.reads);
}

TEST(RWQueueTest, DwellSampleSinkReceivesPerPopSample) {
  RWQueue<int> q;
  q.setNowFn(manualNow);

  std::vector<double> samples;
  q.setDwellSampleSink([&](double dwellNs) { samples.push_back(dwellNs); });

  const auto t0 = std::chrono::steady_clock::now();
  setManualNow(t0);
  q.push(1);
  setManualNow(t0 + std::chrono::milliseconds(10));
  q.push(2);
  setManualNow(t0 + std::chrono::milliseconds(30));
  EXPECT_EQ(1, q.get().value());
  EXPECT_EQ(2, q.get().value());

  ASSERT_EQ(2, samples.size());
  EXPECT_DOUBLE_EQ(30'000'000.0, samples[0]);
  EXPECT_DOUBLE_EQ(20'000'000.0, samples[1]);
}

TEST(RWQueueTest, DwellSampleSinkCanBeCleared) {
  RWQueue<int> q;

  std::vector<double> samples;
  q.setDwellSampleSink([&](double dwellNs) { samples.push_back(dwellNs); });
  q.push(1);
  EXPECT_EQ(1, q.get().value());
  ASSERT_EQ(1, samples.size());

  /* Clearing the sink (e.g. unregistered queue) stops samples. */
  q.setDwellSampleSink(nullptr);
  q.push(2);
  EXPECT_EQ(2, q.get().value());
  EXPECT_EQ(1, samples.size());
  EXPECT_EQ(2, q.getStats().reads);
}

TEST(RWQueueTest, QueuedTimeIsPerQueue) {
  RWQueue<int> q1;
  RWQueue<int> q2;
  q1.setNowFn(manualNow);
  q2.setNowFn(manualNow);

  std::vector<double> samples1, samples2;
  q1.setDwellSampleSink([&](double dwellNs) { samples1.push_back(dwellNs); });
  q2.setDwellSampleSink([&](double dwellNs) { samples2.push_back(dwellNs); });

  const auto t0 = std::chrono::steady_clock::now();
  setManualNow(t0);
  q1.push(1);
  q2.push(1);

  // Each queue samples its own dwell independently.
  setManualNow(t0 + std::chrono::milliseconds(10));
  EXPECT_EQ(1, q1.get().value());
  setManualNow(t0 + std::chrono::milliseconds(50));
  EXPECT_EQ(1, q2.get().value());

  ASSERT_EQ(1, samples1.size());
  ASSERT_EQ(1, samples2.size());
  EXPECT_DOUBLE_EQ(10'000'000.0, samples1[0]);
  EXPECT_DOUBLE_EQ(50'000'000.0, samples2[0]);
}

TEST(RWQueueTest, QueuedTimeZeroForDirectHandoff) {
  RWQueue<int> q;

  std::vector<double> samples;
  q.setDwellSampleSink([&](double dwellNs) { samples.push_back(dwellNs); });

  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);
  manager.addTask([&q]() { EXPECT_EQ(42, q.get().value()); });
  evb.loopOnce();
  ASSERT_EQ(1, q.numPendingReads());

  // A waiting reader takes the value without it ever sitting in the backlog.
  q.push(42);
  evb.loopOnce();
  EXPECT_EQ(0, q.numPendingReads());

  /*
   * Direct handoffs still emit a zero sample so the quantile average stays
   * consistent with the lifetime average below.
   */
  ASSERT_EQ(1, samples.size());
  EXPECT_DOUBLE_EQ(0.0, samples[0]);

  auto stats = q.getStats();
  EXPECT_EQ(1, stats.reads);
}

TEST(RWQueueTest, QueuedTimeCoalescingKeepsTailTime) {
  RWQueue<int> q("coalescing", [](int& existing, int& incoming) {
    existing += incoming;
    return true;
  });
  q.setNowFn(manualNow);

  const auto t0 = std::chrono::steady_clock::now();
  setManualNow(t0);
  q.push(1);
  // Merged into the tail: the survivor keeps the older enqueue time.
  setManualNow(t0 + std::chrono::milliseconds(10));
  q.push(2);
  ASSERT_EQ(1, q.size());

  setManualNow(t0 + std::chrono::milliseconds(20));
  EXPECT_EQ(3, q.get().value());

  auto stats = q.getStats();
  EXPECT_EQ(1, stats.reads);
}

TEST(RWQueueTest, SuppressionsCoalescing) {
  RWQueue<int> q("coalescing", [](int& existing, int& incoming) {
    if (incoming > 0) {
      existing += incoming;
      return true;
    }
    return false;
  });

  q.push(1); // empty queue: appended, nothing to collapse
  EXPECT_EQ(0, q.getStats().suppressions);
  q.push(2); // consumed by the coalescer
  EXPECT_EQ(1, q.getStats().suppressions);
  q.push(-5); // declined: new tail element
  EXPECT_EQ(1, q.getStats().suppressions);
  EXPECT_EQ(2, q.size());
}

TEST(RWQueueTest, SuppressionsReplacePending) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());

  q.push(StateUpdate{"a", 1}); // first of key: plain append
  EXPECT_EQ(0, q.getStats().suppressions);
  q.push(StateUpdate{"a", 2}); // displaces the pending entry
  EXPECT_EQ(1, q.getStats().suppressions);
  q.push(StateUpdate{"b", 1}); // first of a new key
  EXPECT_EQ(1, q.getStats().suppressions);
  EXPECT_EQ(2, q.size());
}

TEST(RWQueueTest, SuppressionsMergeAndDrop) {
  RWQueue<StateUpdate> q("state-reset", getResettingSuppressionPolicy());

  q.push(StateUpdate{"drop", 1}); // DROP action
  EXPECT_EQ(1, q.getStats().suppressions);
  q.push(StateUpdate{"add", 10}); // PURGEABLE: retained, not counted
  EXPECT_EQ(1, q.getStats().suppressions);
  q.push(StateUpdate{"withdraw", 1}); // first of key: appended
  EXPECT_EQ(1, q.getStats().suppressions);
  q.push(StateUpdate{"withdraw", 2}); // folded into the pending entry
  EXPECT_EQ(2, q.getStats().suppressions);
  EXPECT_EQ(1, q.size());
}

TEST(RWQueueTest, SuppressionsZeroForPlainQueue) {
  RWQueue<int> q;
  q.push(1);
  q.push(2);
  EXPECT_EQ(1, q.get().value());
  auto stats = q.getStats();
  EXPECT_EQ(0, stats.suppressions);
  EXPECT_EQ(2, stats.writes);
  EXPECT_EQ(1, stats.reads);
}

TEST(RWQueueTest, QueuedTimeWithStateSuppression) {
  RWQueue<StateUpdate> q("state-suppression", getStateSuppressionPolicy());
  q.setNowFn(manualNow);

  const auto t0 = std::chrono::steady_clock::now();
  setManualNow(t0);
  q.push(StateUpdate{"a", 1});
  setManualNow(t0 + std::chrono::milliseconds(30));
  EXPECT_EQ((StateUpdate{"a", 1}), q.get().value());

  auto stats = q.getStats();
  EXPECT_EQ(1, stats.reads);
}
