/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "openr/messaging/ReplicateQueue.h"
#include <gtest/gtest.h>

#include <algorithm>

#include <folly/fibers/EventBaseLoopController.h>
#include <folly/fibers/FiberManagerMap.h>
#include <folly/io/async/EventBase.h>

using namespace openr::messaging;

TEST(ReplicateQueueTest, BoundedReaderOverflowDoesNotAffectOtherReaders) {
  ReplicateQueue<int> queue;
  auto bounded = queue.getReader(
      "bounded",
      QueueLimits<int>{1, sizeof(int), [](int) { return sizeof(int); }});
  auto fifo = queue.getReader("fifo");
  EXPECT_TRUE(queue.push(1));
  EXPECT_TRUE(queue.push(2));
  EXPECT_EQ(QueueError::QUEUE_OVERFLOW, bounded.get().error());
  EXPECT_EQ(0, bounded.size());
  EXPECT_EQ(1, fifo.get().value());
  EXPECT_EQ(2, fifo.get().value());
  auto replacement = queue.getReader(
      "replacement",
      QueueLimits<int>{1, sizeof(int), [](int) { return sizeof(int); }});
  EXPECT_TRUE(queue.push(3));
  EXPECT_EQ(3, replacement.get().value());
  EXPECT_EQ(3, fifo.get().value());
}

TEST(ReplicateQueueTest, Test) {
  const size_t kNumReaders{16};
  const size_t kTotalWrites{4096};

  ReplicateQueue<int> q;
  folly::EventBase evb;
  auto& manager = folly::fibers::getFiberManager(evb);

  // Add readers
  std::atomic<size_t> totalReads{0};
  std::atomic<size_t> replicatedReads{0};
  for (size_t i = 0; i < kNumReaders; ++i) {
    manager.addTask([reader = q.getReader(),
                     &q,
                     &totalReads,
                     &replicatedReads,
                     i,
                     kTotalWrites]() mutable {
      size_t numReads{0};
      while (true) {
        VLOG(1) << "Reader" << i << " attempting a read";
        auto maybeNum = reader.get();
        if (maybeNum.hasError()) {
          EXPECT_EQ(maybeNum.error(), QueueError::QUEUE_CLOSED);
          break;
        }
        VLOG(1) << "Reader" << i << " got " << maybeNum.value();
        ++numReads;
        ++totalReads;
        if (totalReads == kTotalWrites * kNumReaders) {
          /*
           * Before closing the replicated queue (and hence internal RWQueues),
           * get replication stats and verify that replication reads match the
           * overall reads we expect
           */
          std::vector<RWQueueStats> stats = q.getReplicationStats();
          for (auto& stat : stats) {
            replicatedReads += stat.reads;
          }
          EXPECT_EQ(totalReads, replicatedReads);

          LOG(INFO) << "Closing queue";
          q.close();
        }
      }
      EXPECT_EQ(kTotalWrites, numReads);
      EXPECT_EQ(0, reader.size());
      LOG(INFO) << "Reader" << i << " read " << numReads << " messages.";
    });
  }

  // Add writer task
  std::atomic<size_t> totalWrites{0};
  std::atomic<size_t> replicationWrites{0};
  manager.addTask([&q, &totalWrites, &replicationWrites]() {
    for (size_t i = 0; i < kTotalWrites; ++i) {
      q.push(static_cast<int>(i));
      ++totalWrites;
    }
    LOG(INFO) << "Writer finished pushing " << kTotalWrites << " messages.";

    // Get replicated queue stats
    std::vector<RWQueueStats> stats = q.getReplicationStats();
    for (auto& stat : stats) {
      replicationWrites += stat.writes;
    }
  });

  EXPECT_EQ(kNumReaders, q.getNumReaders()); // All readers should be active
  evb.loop();
  EXPECT_EQ(0, q.getNumReaders()); // All readers should have died

  EXPECT_EQ(kTotalWrites * kNumReaders, totalReads);
  EXPECT_EQ(totalWrites, q.getNumWrites());
  EXPECT_EQ(kTotalWrites * kNumReaders, replicationWrites);
}

TEST(ReplicateQueueTest, OpenQueueTest) {
  ReplicateQueue<int> q;
  auto r1 = q.getReader("r1");
  EXPECT_EQ(1, q.getNumReaders());

  q.close();
  EXPECT_EQ(0, q.getNumReaders());

  // make sure can't add reader when ReplicateQueue is closed
  EXPECT_THROW(q.getReader(), std::runtime_error);

  // reopen queue and make sure reader can be added
  q.open();
  auto r2 = q.getReader("r2");
  EXPECT_EQ(1, q.getNumReaders());

  q.close();
}

TEST(ReplicateQueueTest, ReaderCoalescing) {
  ReplicateQueue<int> q;
  auto plain = q.getReader("plain");
  auto merged = q.getReader("merged", [](int& existing, int& incoming) {
    existing += incoming;
    return true;
  });

  q.push(1);
  q.push(2);
  q.push(3);

  /*
   * Coalescing is per-reader: only the reader created with a coalescer merges;
   * the plain reader still receives every element.
   */
  EXPECT_EQ(3, plain.size());
  EXPECT_EQ(1, merged.size());
  EXPECT_EQ(6, merged.get().value());
  EXPECT_EQ(1, plain.get().value());

  q.close();
}

TEST(ReplicateQueueTest, ReaderStateSuppression) {
  struct StateUpdate {
    std::string key;
    int value;
  };

  ReplicateQueue<StateUpdate> q;
  auto plain = q.getReader("plain", nullptr);
  auto suppressed = q.getReader(
      "suppressed",
      StateSuppressionPolicy<StateUpdate>{[](const StateUpdate& update) {
        return StateSuppressionKey{update.key};
      }});

  q.push(StateUpdate{"a", 1});
  q.push(StateUpdate{"b", 1});
  q.push(StateUpdate{"a", 2});

  EXPECT_EQ(3, plain.size());
  EXPECT_EQ(2, suppressed.size());
  EXPECT_EQ(1, suppressed.get().value().value);
  EXPECT_EQ(2, suppressed.get().value().value);

  q.close();
}

/*
 * Each reader owns an independent RWQueue, so draining only r1 leaves exactly
 * one reader with a completed read. Dwell timing itself is covered
 * deterministically at the RWQueue level (QueuedTimeIsPerQueue); this pins
 * the per-reader plumbing end to end with no wall-clock dependence.
 */
TEST(ReplicateQueueTest, PerReaderQueuedTimeIsIsolated) {
  ReplicateQueue<int> q;
  auto r1 = q.getReader("r1");
  auto r2 = q.getReader("r2");

  q.push(1);
  EXPECT_EQ(1, r1.get().value());

  auto stats = q.getReplicationStats();
  ASSERT_EQ(2, stats.size());
  EXPECT_EQ(1, stats[0].reads + stats[1].reads);
  EXPECT_EQ(0, std::min(stats[0].reads, stats[1].reads));
  EXPECT_EQ(1, std::max(stats[0].reads, stats[1].reads));

  q.close();
}

TEST(ReplicateQueueTest, ReaderIdsSurfaceInStats) {
  ReplicateQueue<int> q;
  auto r1 = q.getReader("consumer-a");
  auto r2 = q.getReader("consumer-b");

  q.push(1);
  EXPECT_EQ(1, r1.get().value());

  // Each reader's explicit ID surfaces in order; per-reader reads stay split.
  auto stats = q.getReplicationStats();
  ASSERT_EQ(2, stats.size());
  EXPECT_EQ("consumer-a", stats[0].queueId);
  EXPECT_EQ("consumer-b", stats[1].queueId);
  EXPECT_EQ(1, stats[0].reads);
  EXPECT_EQ(0, stats[1].reads);

  q.close();
}
