/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/ctrl-server/FibStreamQueue.h>

#include <stdexcept>

#include <fb303/ServiceData.h>

namespace openr {

bool
FibStreamQueue::push(
    std::shared_ptr<const FibStreamUpdate> update,
    size_t bytes,
    const FibStreamLimits& limits) {
  /*
   * Release payloads after unlocking: a large backlog must not hold the queue
   * lock while its routes are destroyed.
   */
  decltype(State::updates) dropped;
  bool queued{false};
  {
    auto state = state_.wlock();
    if (state->closeReason) {
      return false;
    }
    if (state->updates.size() >= limits.maxQueueMessages ||
        (!state->updates.empty() &&
         (bytes > limits.maxQueueBytes ||
          state->bytes > limits.maxQueueBytes - bytes))) {
      state->closeReason = folly::make_exception_wrapper<std::runtime_error>(
          "FIB stream queue limit exceeded; fetch a new snapshot and resubscribe");
      state->closedAt = std::chrono::steady_clock::now();
      dropped.swap(state->updates);
      state->bytes = 0;
      facebook::fb303::fbData->addStatValue(
          "subscribers.fib.overflow_drops", 1, facebook::fb303::COUNT);
    } else {
      state->updates.emplace_back(std::move(update), bytes);
      state->bytes += bytes;
      queued = true;
    }
  }
  available_.signal();
  return queued;
}

folly::coro::movable_task<FibStreamUpdate>
FibStreamQueue::pop() {
  co_await available_.co_wait();
  std::shared_ptr<const FibStreamUpdate> update;
  {
    auto state = state_.wlock();
    if (state->closeReason) {
      state->closeReason.throw_exception();
    }
    auto entry = std::move(state->updates.front());
    state->updates.pop_front();
    state->bytes -= entry.second;
    update = std::move(entry.first);
    ++state->sentMessages;
    state->lastSendTime = std::chrono::system_clock::now();
  }
  /*
   * Other subscribers may read this payload concurrently. Copy it even if
   * use_count() happens to be one: that does not order their earlier reads.
   */
  co_return *update;
}

void
FibStreamQueue::close(folly::exception_wrapper reason) {
  decltype(State::updates) dropped;
  {
    auto state = state_.wlock();
    if (state->closeReason) {
      return;
    }
    state->closeReason = std::move(reason);
    state->closedAt = std::chrono::steady_clock::now();
    dropped.swap(state->updates);
    state->bytes = 0;
  }
  available_.signal();
}

bool
FibStreamQueue::isClosed() const {
  return static_cast<bool>(state_.rlock()->closeReason);
}

FibStreamQueue::CloseConnection
FibStreamQueue::takeExpiredCloseConnection(
    std::chrono::steady_clock::time_point now,
    std::chrono::milliseconds gracePeriod) {
  auto state = state_.wlock();
  if (!state->closedAt || now - *state->closedAt < gracePeriod ||
      state->disconnectRequested) {
    return {};
  }
  state->disconnectRequested = true;
  return closeConnection_;
}

size_t
FibStreamQueue::queuedBytes() const {
  return state_.rlock()->bytes;
}

thrift::StreamSubscriberInfo
FibStreamQueue::getSubscriberInfo() const {
  auto state = state_.rlock();
  thrift::StreamSubscriberInfo info;
  info.subscriber_id() = id_;
  info.uptime() = std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - upSince_)
                      .count();
  info.last_msg_sent_time() =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          state->lastSendTime.time_since_epoch())
          .count();
  info.total_streamed_msgs() = state->sentMessages;
  return info;
}

} // namespace openr
