/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <deque>
#include <functional>
#include <memory>
#include <optional>
#include <variant>

#include <folly/ExceptionWrapper.h>
#include <folly/Synchronized.h>
#include <folly/coro/Task.h>
#include <folly/fibers/Semaphore.h>

#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Types_types.h>

namespace openr {

enum class FibStreamType { NORMAL, DETAIL };
using FibStreamUpdate =
    std::variant<thrift::RouteDatabaseDelta, thrift::RouteDatabaseDeltaDetail>;

/*
 * Applied with enable_ctrl_thrift_server_limits. The byte budget measures
 * serialized payloads; the message cap also bounds per-entry queue overhead.
 * One oversized update may occupy an otherwise empty queue.
 */
struct FibStreamLimits {
  size_t maxSubscribers;
  size_t maxQueueBytes;
  size_t maxQueueMessages;
};

/*
 * One producer and one coroutine consumer. Overflow terminates the stream:
 * dropping or merging deltas could invalidate the client's snapshot.
 * Messages shared by the fan-out are immutable (e.g. two normal streams
 * reference the same RouteDatabaseDelta).
 */
class FibStreamQueue {
 public:
  using CloseConnection = std::function<void(std::weak_ptr<FibStreamQueue>)>;
  FibStreamQueue(
      int64_t id, FibStreamType type, CloseConnection closeConnection = {})
      : id_(id), type_(type), closeConnection_(std::move(closeConnection)) {}
  /*
   * Nonblocking fan-out: false means the queue is closed, including overflow.
   * An empty queue accepts one update regardless of its byte size.
   */
  bool push(
      std::shared_ptr<const FibStreamUpdate> update,
      size_t bytes,
      const FibStreamLimits& limits);
  folly::coro::movable_task<FibStreamUpdate> pop();
  void close(folly::exception_wrapper reason);
  bool isClosed() const;
  CloseConnection takeExpiredCloseConnection(
      std::chrono::steady_clock::time_point now,
      std::chrono::milliseconds gracePeriod);
  size_t queuedBytes() const;
  thrift::StreamSubscriberInfo getSubscriberInfo() const;
  FibStreamType
  type() const {
    return type_;
  }

 private:
  struct State {
    std::deque<std::pair<std::shared_ptr<const FibStreamUpdate>, size_t>>
        updates;
    size_t bytes{0};
    folly::exception_wrapper closeReason;
    std::optional<std::chrono::steady_clock::time_point> closedAt;
    bool disconnectRequested{false};
    int64_t sentMessages{0};
    std::chrono::system_clock::time_point lastSendTime;
  };
  const int64_t id_;
  const FibStreamType type_;
  const CloseConnection closeConnection_;
  const std::chrono::steady_clock::time_point upSince_{
      std::chrono::steady_clock::now()};
  folly::Synchronized<State> state_;
  /*
   * One token per update, plus one terminal token for close or overflow.
   * There is one consumer; co_wait() propagates stream cancellation.
   */
  folly::fibers::Semaphore available_{0};
};

} // namespace openr
