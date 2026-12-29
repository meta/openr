/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <any>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <deque>
#include <functional>
#include <iterator>
#include <list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <string_view>
#include <utility>

#include <folly/Expected.h>
#include <folly/container/F14Map.h>
#include <folly/fibers/Baton.h>
#if FOLLY_HAS_COROUTINES
#include <folly/coro/Task.h>
#endif

namespace openr::messaging {

enum class QueueError {
  QUEUE_CLOSED,
  QUEUE_OVERFLOW,
};

/*
 * FIFO budgets, independent of coalescing. A size charge must account for
 * variable payloads; maxMessages separately bounds queue-entry overhead.
 * Overflow discards pending data and permanently fails this reader.
 * An empty queue accepts one update of any byte size. sizeOf runs before
 * taking the queue lock and must be safe for concurrent calls.
 */
template <typename ValueType>
struct QueueLimits {
  size_t maxMessages;
  size_t maxBytes;
  std::function<size_t(const ValueType&)> sizeOf;
};

enum class StateSuppressionAction {
  /* Discard this value without delivering it to the reader. */
  DROP,
  /* Replace an older pending value with the same state key. */
  REPLACE_PENDING,
  /*
   * Fold the incoming value into the older pending value with the same state
   * key, then move that pending value to the tail. Requires
   * StateSuppressionPolicy::mergeIntoPending.
   */
  MERGE_PENDING,
  /* Retain this value until a later MERGE_PENDING_AND_PURGE action. */
  PURGEABLE,
  /*
   * Merge with older pending state for this key, discard all PURGEABLE values,
   * and move the merged value to the tail.
   */
  MERGE_PENDING_AND_PURGE,
  /*
   * Retain this value and reset suppression history for its key. An empty key
   * resets suppression history for every key.
   */
  KEY_BARRIER,
};

/**
 * Describes how a queued value participates in keyed state suppression.
 *
 * Keys are scoped to one reader. The queue does not interpret their contents;
 * the caller must provide a collision-free encoding of its logical identity.
 */
struct StateSuppressionKey {
  std::string key;
  StateSuppressionAction action{StateSuppressionAction::REPLACE_PENDING};
};

/**
 * Explicit policy wrapper for constructing a keyed state-suppression reader.
 *
 * Keeping this distinct from the tail-coalescing callback makes the two queue
 * modes mutually exclusive and leaves `getReader("id", nullptr)` unambiguous.
 */
template <typename ValueType>
struct StateSuppressionPolicy {
  std::function<StateSuppressionKey(const ValueType&)> classify;
  /*
   * Preserve FIFO behavior while the pending depth is at or below this value.
   * A value of zero enables suppression as soon as data is queued.
   *
   * This exists because REPLACE_PENDING drops state, so a burst below the
   * threshold stays observable. A policy providing mergeIntoPending MUST set
   * this to zero; activation-time merging is not supported.
   */
  size_t activationThreshold{0};
  /*
   * Required when `classify` can return MERGE_PENDING or
   * MERGE_PENDING_AND_PURGE. Must fold `incoming` into `pending`; `pending`
   * survives and moves to the tail while `incoming` is discarded. Runs under
   * the queue lock; keep it cheap.
   */
  std::function<void(ValueType& pending, ValueType& incoming)> mergeIntoPending{
      nullptr};
};

// Stats recording of
struct RWQueueStats {
  std::string queueId; // TODO: Change to const post T98477650
  const size_t reads{0};
  const size_t writes{0};
  const size_t size{0};
  /*
   * Number of pushed messages collapsed by state suppression instead of
   * growing the backlog: consumed by the tail coalescer, dropped, replaced
   * a pending entry, or merged into one. First-time keys, barriers, and
   * retained purgeables are not counted.
   */
  const size_t suppressions{0};
};

template <typename ValueType>
class RWQueue;

/**
 * Read-only interface for RWQueue class.
 */
template <typename ValueType>
class RQueue {
 public:
  explicit RQueue(std::shared_ptr<RWQueue<ValueType>> queue);
  virtual ~RQueue() = default;

  /**
   * Blocking read for native threads/fibers. In-case of fibers, the fiber
   * performing blocking read will be suspended.
   */
  folly::Expected<ValueType, QueueError> get();

#if FOLLY_HAS_COROUTINES
  /**
   * Read methods for co-routines
   */
  folly::coro::movable_task<folly::Expected<ValueType, QueueError>> getCoro();
#endif

  // Utility function to retrieve size of pending data in underlying queue
  size_t size();

  std::optional<QueueError> getError() const;

  // Utility function to obtain name of the queue
  std::string getReaderId();

 protected:
  // We only hold reference of above queue
  std::shared_ptr<RWQueue<ValueType>> queue_{nullptr};
};

/**
 * Multiple writers and readers. We use lock internally to protect the data.
 * Code in critical path is minimal and ensures that readers/writers will never
 * block each other because of lock.
 *
 *There are various get (blocking and async) methods to retrieve typed object.
 *
 * After closing queue, all subsequent push are ignored and return false. All
 * subsequent reads return QUEUE_CLOSED error
 */
template <typename ValueType>
class RWQueue {
 public:
  using Clock = std::chrono::steady_clock;
  using NowFn = Clock::time_point (*)();

  static Clock::time_point
  defaultNow() {
    return Clock::now();
  }

  RWQueue();
  explicit RWQueue(const std::string&);
  RWQueue(const std::string& queueId, QueueLimits<ValueType> limits);
  /**
   * Construct with an optional push-time coalescer. When set and the queue is
   * non-empty at push time, the incoming value is offered to merge into the
   * current tail element (existing) instead of being appended; if the coalescer
   * returns true it consumed `incoming` (nothing is appended), bounding the
   * queue depth for eventually-consistent consumers even when the reader is
   * slow/stalled. Returns false to append as usual (e.g. for non-mergeable
   * element types/boundaries).
   *
   * NOTE: `coalesceFn` is invoked while the queue's internal lock is held, so
   * it must be cheap/bounded -- an expensive coalescer serializes concurrent
   * producers. Intended for single-producer, latest-state-wins readers.
   */
  RWQueue(
      const std::string& queueId,
      std::function<bool(ValueType& existing, ValueType& incoming)> coalesceFn);
  /**
   * Construct with keyed state suppression. At most one pending suppressible
   * value is retained for each key. A replacement is moved to the tail so the
   * surviving values retain their production order. A key barrier is appended
   * and prevents later values for that key from replacing earlier state. An
   * empty-key barrier protects all earlier state.
   *
   * Suppression begins only after the pending depth exceeds
   * `activationThreshold`. The existing FIFO backlog is classified and
   * compacted at activation. Suppression remains active until the queue drains.
   * The classifier runs under the queue lock and must be cheap.
   */
  RWQueue(
      const std::string& queueId,
      StateSuppressionPolicy<ValueType> stateSuppressionPolicy);
  ~RWQueue();

  /**
   * Non blocking push. Any typed value can be pushed!
   * Return true/false!!
   */
  template <typename ValueTypeT>
  bool push(ValueTypeT&& val);

  /**
   * Blocking read for native threads/fibers. In-case of fibers, the fiber
   * performing blocking read will be suspended.
   */
  folly::Expected<ValueType, QueueError> get();

#if FOLLY_HAS_COROUTINES
  /**
   * Read methods for co-routines
   */
  folly::coro::movable_task<folly::Expected<ValueType, QueueError>> getCoro();
#endif

  /**
   * Close the queue. All new push will be ignored and pending data will be lost
   */
  void close();
  bool isClosed();
  std::optional<QueueError> getError();

  /**
   * Get the queue id (name)
   */
  std::string getQueueId();

  /**
   * Return size of the current queue (number of data elements)
   */
  size_t size();

  /**
   * Return number of active reads
   */
  size_t numPendingReads();

  /**
   * Return the number of messages written to the queue
   */
  size_t numWrites();

  /**
   * Return the number of messages processed by readers
   */
  size_t numReads();

  /**
   * Package and return the individual queue stats.
   */
  RWQueueStats getStats();

  /*
   * Test hook (UT only): override the clock used for enqueue timestamps and
   * dwell computation, forwarded to the state-suppression queue when present.
   */
  void setNowFn(NowFn nowFn);

  /*
   * Per-dequeue dwell sample in integer nanoseconds (the native
   * steady_clock capture precision), invoked on the pop path for every
   * message (backlog pops and direct handoffs, the latter as zero). No
   * truncation or scaling is applied. The sink feeds the rolling-window
   * quantile stat, so it runs under the queue lock and must be cheap and
   * non-blocking (same constraint as coalesceFn_).
   */
  using DwellSampleSink = std::function<void(double dwellNs)>;
  void setDwellSampleSink(DwellSampleSink sink);

 private:
  /* Requires lock_; direct handoffs do not consume the backlog budget. */
  bool checkLimits(size_t bytes) const;

  // Name/id of the queue
  std::string queueId_;

  struct PendingRead {
    folly::fibers::Baton baton;
    std::optional<ValueType> data;
    QueueError error{QueueError::QUEUE_CLOSED};
  };

  class StateSuppressionQueue {
   public:
    explicit StateSuppressionQueue(
        StateSuppressionPolicy<ValueType> stateSuppressionPolicy, NowFn nowFn)
        : activationThreshold_(stateSuppressionPolicy.activationThreshold),
          suppressionActive_(activationThreshold_ == 0),
          classifyState_(std::move(stateSuppressionPolicy.classify)),
          mergeIntoPending_(std::move(stateSuppressionPolicy.mergeIntoPending)),
          nowFn_(nowFn) {
      CHECK(classifyState_);
      /*
       * activateSuppression() walks the backlog calling indexPendingState,
       * which coalesces by erasing and splicing nodes underneath that walk.
       * Compacting an existing backlog this way is not implemented. A
       * coalescing reader loses no state and has no reason to delay activation.
       */
      CHECK(!mergeIntoPending_ || activationThreshold_ == 0)
          << "mergeIntoPending requires activationThreshold 0";
    }

    void
    setNowFn(NowFn nowFn) {
      nowFn_ = nowFn;
    }

    /*
     * Returns true when the push was collapsed by suppression instead of
     * growing the backlog: dropped, displaced a pending entry, or merged
     * into one. Plain appends (first-time keys, barriers, retained
     * purgeables, pre-activation backlog) return false.
     */
    template <typename ValueTypeT>
    bool
    push(ValueTypeT&& val) {
      const auto now = nowFn_();
      if (!suppressionActive_) {
        queue_.emplace_back(std::nullopt, std::forward<ValueTypeT>(val), now);
        if (queue_.size() > activationThreshold_) {
          activateSuppression();
        }
        return false;
      }

      auto key = classifyState_(val);
      queue_.emplace_back(std::move(key), std::forward<ValueTypeT>(val), now);
      return indexPendingState(std::prev(queue_.end()));
    }

    bool
    shouldDrop(const ValueType& value) const {
      return classifyState_(value).action == StateSuppressionAction::DROP;
    }

    /*
     * Pops the head value along with its enqueue timestamp so the caller can
     * record the queue dwell time. A merged survivor keeps its original
     * (older) enqueue time; a replacement carries the newer value's time.
     */
    std::pair<ValueType, std::chrono::steady_clock::time_point>
    pop() {
      auto stateIt = queue_.begin();
      if (suppressionActive_) {
        CHECK(stateIt->stateKey.has_value());
        const auto& stateKey = *stateIt->stateKey;
        /*
         * A barrier may have removed this mapping while leaving the value in
         * the list. Erase only when the index still names this value.
         */
        if (stateKey.action == StateSuppressionAction::REPLACE_PENDING ||
            stateKey.action == StateSuppressionAction::MERGE_PENDING ||
            stateKey.action ==
                StateSuppressionAction::MERGE_PENDING_AND_PURGE) {
          if (auto it = pendingStateByKey_.find(std::string_view{stateKey.key});
              it != pendingStateByKey_.end() && it->second == stateIt) {
            pendingStateByKey_.erase(it);
          }
        }
      }
      auto value = std::move(stateIt->value);
      const auto enqueueTime = stateIt->enqueueTime;
      queue_.erase(stateIt);
      if (queue_.empty() && activationThreshold_ != 0) {
        pendingStateByKey_.clear();
        suppressionActive_ = false;
      }
      return {std::move(value), enqueueTime};
    }

    bool
    empty() const {
      return queue_.empty();
    }

    size_t
    size() const {
      return queue_.size();
    }

    void
    clear() {
      pendingStateByKey_.clear();
      queue_.clear();
      suppressionActive_ = activationThreshold_ == 0;
    }

   private:
    struct PendingState {
      std::optional<StateSuppressionKey> stateKey;
      ValueType value;
      std::chrono::steady_clock::time_point enqueueTime;

      /*
       * In-place constructors so emplace_back forwards the value directly
       * into list storage with a single construction -- no temporary node.
       */
      PendingState(
          std::optional<StateSuppressionKey> k,
          ValueType&& v,
          std::chrono::steady_clock::time_point t)
          : stateKey(std::move(k)), value(std::move(v)), enqueueTime(t) {}
      PendingState(
          std::optional<StateSuppressionKey> k,
          const ValueType& v,
          std::chrono::steady_clock::time_point t)
          : stateKey(std::move(k)), value(v), enqueueTime(t) {}
    };

    using StateIterator = typename std::list<PendingState>::iterator;

    void
    activateSuppression() {
      CHECK(!suppressionActive_);
      for (auto stateIt = queue_.begin(); stateIt != queue_.end(); ++stateIt) {
        stateIt->stateKey.emplace(classifyState_(stateIt->value));
        indexPendingState(stateIt);
      }
      suppressionActive_ = true;
    }

    /*
     * Indexes a newly pushed node, collapsing it against pending state for
     * its key. Returns true when the push was suppressed instead of growing
     * the backlog: dropped, displaced a pending entry for the same key, or
     * merged into one. Activation-time compaction ignores the result.
     */
    bool
    indexPendingState(StateIterator stateIt) {
      CHECK(stateIt->stateKey.has_value());
      // Copied: the referenced node may be erased below.
      const auto action = stateIt->stateKey->action;

      if (action == StateSuppressionAction::DROP) {
        queue_.erase(stateIt);
        return true;
      }

      if (action == StateSuppressionAction::KEY_BARRIER) {
        if (stateIt->stateKey->key.empty()) {
          pendingStateByKey_.clear();
        } else {
          pendingStateByKey_.erase(std::string_view{stateIt->stateKey->key});
        }
        return false;
      }

      if (action == StateSuppressionAction::PURGEABLE) {
        return false;
      }

      auto survivorIt = stateIt;
      bool suppressed{false};
      /*
       * Erase and append rather than overwrite in place. This preserves the
       * production order of surviving state: A1, B1, A2 becomes B1, A2.
       */
      if (auto it =
              pendingStateByKey_.find(std::string_view{stateIt->stateKey->key});
          it != pendingStateByKey_.end()) {
        const auto previousStateIt = it->second;
        pendingStateByKey_.erase(it);
        if (action == StateSuppressionAction::MERGE_PENDING ||
            action == StateSuppressionAction::MERGE_PENDING_AND_PURGE) {
          CHECK(mergeIntoPending_)
              << "merge action requires a mergeIntoPending callback";
          /*
           * Fold into the OLDER value so the callback sees the two in
           * production order, then splice that node to the tail so survivor
           * ordering matches REPLACE_PENDING.
           *
           * Splicing rather than assigning the merged value into this node
           * keeps ValueType free of any assignability requirement -- RWQueue
           * is instantiated with types holding const members.
           */
          mergeIntoPending_(previousStateIt->value, stateIt->value);
          queue_.erase(stateIt);
          queue_.splice(queue_.end(), queue_, previousStateIt);
          survivorIt = previousStateIt;
        } else {
          queue_.erase(previousStateIt);
        }
        suppressed = true;
      }
      if (action == StateSuppressionAction::MERGE_PENDING_AND_PURGE) {
        queue_.remove_if([](const PendingState& pendingState) {
          return pendingState.stateKey->action ==
              StateSuppressionAction::PURGEABLE;
        });
      }
      CHECK(
          pendingStateByKey_
              .emplace(std::string_view{survivorIt->stateKey->key}, survivorIt)
              .second);
      return suppressed;
    }

    std::list<PendingState> queue_;
    folly::
        F14FastMap<std::string_view, typename std::list<PendingState>::iterator>
            pendingStateByKey_;
    size_t activationThreshold_{0};
    bool suppressionActive_{true};
    std::function<StateSuppressionKey(const ValueType&)> classifyState_;
    std::function<void(ValueType& pending, ValueType& incoming)>
        mergeIntoPending_;
    NowFn nowFn_;
  };

  /**
   * Implementation for reading a pending or future data element.
   *
   * @returns true/false indicating if immediate read is performed
   * @returns QUEUE_CLOSED error if queue is closed.
   */
  folly::Expected<bool, QueueError> getAnyImpl(PendingRead& pendingRead);

  // Lock to protect below private variables
  std::mutex lock_;

  // State of queue
  bool closed_{false};
  QueueError closeError_{QueueError::QUEUE_CLOSED};
  std::optional<QueueLimits<ValueType>> limits_;
  size_t queuedBytes_{0};

  // Pending reads - readers are actively waiting for data
  std::deque<std::reference_wrapper<PendingRead>> pendingReads_;

  struct QueuedEntry {
    ValueType value;
    std::chrono::steady_clock::time_point enqueueTime;
    size_t bytes{0};

    /*
     * In-place constructors so emplace_back forwards the value directly into
     * deque storage with a single construction -- no temporary entry.
     */
    QueuedEntry(
        ValueType&& v, std::chrono::steady_clock::time_point t, size_t b = 0)
        : value(std::move(v)), enqueueTime(t), bytes(b) {}
    QueuedEntry(
        const ValueType& v,
        std::chrono::steady_clock::time_point t,
        size_t b = 0)
        : value(v), enqueueTime(t), bytes(b) {}
  };

  /*
   * Existing FIFO storage for ordinary and tail-coalescing readers. Each
   * entry carries its enqueue timestamp so the pop path can record the time
   * the message spent waiting in the queue.
   */
  std::deque<QueuedEntry> queue_;

  /*
   * Optional push-time coalescer (see constructor). Set once at construction;
   * nullptr means normal append behavior.
   */
  std::function<bool(ValueType& existing, ValueType& incoming)> coalesceFn_{
      nullptr};

  /*
   * Clock for enqueue timestamps and pop-time dwell computation. Plain
   * function pointer (defaulting to Clock::now) so the common case costs one
   * indirect call; tests override it via setNowFn for deterministic timing.
   * Declared before stateSuppressionQueue_ so constructors can pass it in.
   */
  NowFn nowFn_{defaultNow};

  /*
   * Allocated only for readers that explicitly enable keyed state suppression.
   * Ordinary and tail-coalescing readers continue through the existing queue_
   * and coalesceFn_ path.
   */
  std::unique_ptr<StateSuppressionQueue> stateSuppressionQueue_;

  // Sent messages
  size_t writes_{0};

  // Received messages
  std::atomic<size_t> reads_{0};

  /*
   * Optional per-dequeue dwell-sample sink (see setDwellSampleSink).
   * Guarded by lock_.
   */
  DwellSampleSink dwellSampleSink_{nullptr};

  /*
   * Number of pushed messages collapsed by state suppression instead of
   * growing the backlog (see RWQueueStats::suppressions). Guarded by lock_.
   */
  size_t suppressions_{0};

  /*
   * Fold one dequeued message's dwell time into the sample sink.
   * Must be called with lock_ held.
   */
  void recordQueueDwellTime(
      std::chrono::steady_clock::time_point enqueueTime,
      std::chrono::steady_clock::time_point now);
};

} // namespace openr::messaging

#include <openr/messaging/Queue-inl.h>
