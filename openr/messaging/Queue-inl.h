/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <folly/logging/xlog.h>
#include <string>
#include "openr/messaging/Queue.h"
namespace openr::messaging {

template <typename ValueType>
RQueue<ValueType>::RQueue(std::shared_ptr<RWQueue<ValueType>> queue)
    : queue_(std::move(queue)) {
  assert(queue_);
}

template <typename ValueType>
folly::Expected<ValueType, QueueError>
RQueue<ValueType>::get() {
  return queue_->get();
}

#if FOLLY_HAS_COROUTINES
template <typename ValueType>
folly::coro::movable_task<folly::Expected<ValueType, QueueError>>
RQueue<ValueType>::getCoro() {
  auto val = co_await queue_->getCoro();
  co_return val;
}
#endif

template <typename ValueType>
size_t
RQueue<ValueType>::size() {
  return queue_->size();
}

template <typename ValueType>
std::optional<QueueError>
RQueue<ValueType>::getError() const {
  return queue_->getError();
}

template <typename ValueType>
std::string
RQueue<ValueType>::getReaderId() {
  return queue_->queueId();
}

template <typename ValueType>
RWQueue<ValueType>::RWQueue() = default;

template <typename ValueType>
RWQueue<ValueType>::RWQueue(const std::string& queueId) : queueId_(queueId) {}

template <typename ValueType>
RWQueue<ValueType>::RWQueue(
    const std::string& queueId, QueueLimits<ValueType> limits)
    : queueId_(queueId), limits_(std::move(limits)) {
  XCHECK(limits_->sizeOf);
}

template <typename ValueType>
RWQueue<ValueType>::RWQueue(
    const std::string& queueId,
    std::function<bool(ValueType&, ValueType&)> coalesceFn)
    : queueId_(queueId), coalesceFn_(std::move(coalesceFn)) {}

template <typename ValueType>
RWQueue<ValueType>::RWQueue(
    const std::string& queueId,
    StateSuppressionPolicy<ValueType> stateSuppressionPolicy)
    : queueId_(queueId),
      stateSuppressionQueue_(
          std::make_unique<StateSuppressionQueue>(
              std::move(stateSuppressionPolicy), nowFn_)) {}

template <typename ValueType>
RWQueue<ValueType>::~RWQueue() {
  close();
}

template <typename ValueType>
bool
RWQueue<ValueType>::checkLimits(size_t bytes) const {
  if (!limits_ || !pendingReads_.empty()) {
    return true;
  }
  if (queue_.size() >= limits_->maxMessages) {
    return false;
  }
  return queue_.empty() ||
      (bytes <= limits_->maxBytes && queuedBytes_ <= limits_->maxBytes - bytes);
}

template <typename ValueType>
template <typename ValueTypeT>
bool
RWQueue<ValueType>::push(ValueTypeT&& val) {
  /* Destroy an overflow backlog after releasing the queue lock. */
  std::optional<std::deque<QueuedEntry>> dropped;
  const auto bytes = limits_ ? limits_->sizeOf(val) : 0;
  std::lock_guard<std::mutex> l(lock_);

  // If queue is closed, don't enqueue
  if (closed_) {
    return false;
  }

  if (!checkLimits(bytes)) {
    closed_ = true;
    closeError_ = QueueError::QUEUE_OVERFLOW;
    dropped.emplace().swap(queue_);
    queuedBytes_ = 0;
    return false;
  }

  if (stateSuppressionQueue_ && stateSuppressionQueue_->shouldDrop(val)) {
    ++writes_;
    ++suppressions_;
    return true;
  }

  /*
   * Handed directly to a waiting reader: the message never waits in the
   * backlog, so a 0-ns dwell sample is emitted to keep the quantile
   * average consistent with the reads count.
   */
  if (pendingReads_.size()) {
    // Unblock a pending read
    auto& pendingRead = pendingReads_.front().get();
    pendingRead.data.emplace(std::forward<ValueTypeT>(val));
    pendingRead.baton.post();
    pendingReads_.pop_front();
    if (dwellSampleSink_) {
      dwellSampleSink_(0.0);
    }
  } else if (stateSuppressionQueue_) {
    if (stateSuppressionQueue_->push(std::forward<ValueTypeT>(val))) {
      ++suppressions_;
    }
  } else if (coalesceFn_ && !queue_.empty()) {
    /*
     * Offer the incoming value to be merged into the pending tail element. If
     * the coalescer consumes it (returns true) nothing is appended, bounding
     * the backlog even when the reader is slow/stalled; otherwise append it.
     * A consumed value keeps the surviving tail's enqueue time, so no clock
     * read happens on that path.
     */
    ValueType incoming(std::forward<ValueTypeT>(val));
    if (!coalesceFn_(queue_.back().value, incoming)) {
      queue_.emplace_back(std::move(incoming), nowFn_());
    } else {
      ++suppressions_;
    }
  } else {
    // Add data into the queue
    queue_.emplace_back(std::forward<ValueTypeT>(val), nowFn_(), bytes);
    queuedBytes_ += bytes;
  }
  ++writes_;

  return true;
}

template <typename ValueType>
folly::Expected<ValueType, QueueError>
RWQueue<ValueType>::get() {
  PendingRead pendingRead;

  // Queue is closed
  auto maybeImmediateRead = getAnyImpl(pendingRead);
  if (maybeImmediateRead.hasError()) {
    return folly::makeUnexpected(maybeImmediateRead.error());
  }

  /*
   * Post our own baton if read is immediate (for)
   * XXX: This will evenly distribute elements between readers when queue
   * and also ensures fiber-fairness
   */
  if (maybeImmediateRead.value()) {
    CHECK(pendingRead.data);
    pendingRead.baton.post();
  }

  // Wait for baton and read the data
  pendingRead.baton.wait();
  if (pendingRead.data) {
    ++reads_;
    return std::move(pendingRead.data).value();
  }
  return folly::makeUnexpected(pendingRead.error);
}

#if FOLLY_HAS_COROUTINES
template <typename ValueType>
folly::coro::movable_task<folly::Expected<ValueType, QueueError>>
RWQueue<ValueType>::getCoro() {
  PendingRead pendingRead;

  // Queue is closed
  auto maybeImmediateRead = getAnyImpl(pendingRead);
  if (maybeImmediateRead.hasError()) {
    co_return folly::makeUnexpected(maybeImmediateRead.error());
  }

  // Wait if there is no data
  if (maybeImmediateRead.value()) {
    CHECK(pendingRead.data);
    pendingRead.baton.post();
  }

  // Wait for baton and read the data
  co_await pendingRead.baton;
  if (pendingRead.data) {
    ++reads_;
    co_return std::move(pendingRead.data).value();
  }
  co_return folly::makeUnexpected(pendingRead.error);
}
#endif

template <typename ValueType>
folly::Expected<bool, QueueError>
RWQueue<ValueType>::getAnyImpl(PendingRead& pendingRead) {
  std::lock_guard<std::mutex> l(lock_);

  // If queue is closed, return immediately
  if (closed_) {
    return folly::makeUnexpected(closeError_);
  }

  /*
   * The clock is read only on paths that actually pop a message. When the
   * backlog is empty the reader just parks on pendingReads_, so no timestamp
   * is needed.
   */
  if (stateSuppressionQueue_ && !stateSuppressionQueue_->empty()) {
    const auto now = nowFn_();
    auto [value, enqueueTime] = stateSuppressionQueue_->pop();
    recordQueueDwellTime(enqueueTime, now);
    pendingRead.data.emplace(std::move(value));
    return true;
  }

  if (!queue_.empty()) {
    const auto now = nowFn_();
    auto entry = std::move(queue_.front());
    queue_.pop_front();
    queuedBytes_ -= entry.bytes;
    recordQueueDwellTime(entry.enqueueTime, now);
    pendingRead.data.emplace(std::move(entry.value));
    return true;
  }

  // Else enqueue read request
  pendingReads_.emplace_back(pendingRead);
  return false;
}

template <typename ValueType>
void
RWQueue<ValueType>::close() {
  std::lock_guard<std::mutex> l(lock_);

  if (not closed_) {
    closed_ = true;
    // Either one of these must be zero
    assert(
        pendingReads_.empty() ||
        (queue_.empty() &&
         (!stateSuppressionQueue_ || stateSuppressionQueue_->empty())));
    // Set empy value to all pending reads
    while (pendingReads_.size()) {
      auto& pendingRead = pendingReads_.front().get();
      pendingRead.baton.post();
      pendingReads_.pop_front();
    }
    queue_.clear();
    queuedBytes_ = 0;
    if (stateSuppressionQueue_) {
      stateSuppressionQueue_->clear();
    }
  }
}

template <typename ValueType>
bool
RWQueue<ValueType>::isClosed() {
  std::lock_guard<std::mutex> l(lock_);
  return closed_;
}

template <typename ValueType>
std::optional<QueueError>
RWQueue<ValueType>::getError() {
  std::lock_guard<std::mutex> l(lock_);
  return closed_ ? std::optional{closeError_} : std::nullopt;
}

template <typename ValueType>
std::string
RWQueue<ValueType>::getQueueId() {
  return queueId_;
}

template <typename ValueType>
size_t
RWQueue<ValueType>::size() {
  std::lock_guard<std::mutex> l(lock_);
  return stateSuppressionQueue_ ? stateSuppressionQueue_->size()
                                : queue_.size();
}

template <typename ValueType>
size_t
RWQueue<ValueType>::numPendingReads() {
  std::lock_guard<std::mutex> l(lock_);
  return pendingReads_.size();
}

template <typename ValueType>
size_t
RWQueue<ValueType>::numWrites() {
  std::lock_guard<std::mutex> l(lock_);
  return writes_;
}

template <typename ValueType>
size_t
RWQueue<ValueType>::numReads() {
  std::lock_guard<std::mutex> l(lock_);
  return reads_;
}

template <typename ValueType>
void
RWQueue<ValueType>::recordQueueDwellTime(
    std::chrono::steady_clock::time_point enqueueTime,
    std::chrono::steady_clock::time_point now) {
  const auto dwellNs = static_cast<uint64_t>(
      std::chrono::duration_cast<std::chrono::nanoseconds>(now - enqueueTime)
          .count());
  if (dwellSampleSink_) {
    dwellSampleSink_(static_cast<double>(dwellNs));
  }
}

template <typename ValueType>
void
RWQueue<ValueType>::setNowFn(NowFn nowFn) {
  std::lock_guard<std::mutex> l(lock_);
  nowFn_ = nowFn;
  if (stateSuppressionQueue_) {
    stateSuppressionQueue_->setNowFn(nowFn);
  }
}

template <typename ValueType>
void
RWQueue<ValueType>::setDwellSampleSink(DwellSampleSink sink) {
  std::lock_guard<std::mutex> l(lock_);
  dwellSampleSink_ = std::move(sink);
}

template <typename ValueType>
RWQueueStats
RWQueue<ValueType>::getStats() {
  std::lock_guard<std::mutex> l(lock_);
  return RWQueueStats{
      queueId_,
      reads_,
      writes_,
      stateSuppressionQueue_ ? stateSuppressionQueue_->size() : queue_.size(),
      suppressions_};
}

} // namespace openr::messaging
