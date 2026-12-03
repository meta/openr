/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <memory>
#include <vector>

#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/synchronization/SaturatingSemaphore.h>

#include <openr/ctrl-server/FibStreamQueue.h>

namespace openr {

struct DecisionRouteUpdate;

/*
 * Both FIB APIs share admission. A generator owns its queue; even a closed,
 * paused stream keeps its admission slot until Thrift destroys that queue.
 * The registry holds weak references, so destroying an unstarted generator
 * also releases its slot. Queues can safely outlive the handler.
 */
class FibStreamRegistry
    : public std::enable_shared_from_this<FibStreamRegistry> {
 public:
  FibStreamRegistry() = default;
  ~FibStreamRegistry();
  FibStreamRegistry(const FibStreamRegistry&) = delete;
  FibStreamRegistry& operator=(const FibStreamRegistry&) = delete;
  FibStreamRegistry(FibStreamRegistry&&) = delete;
  FibStreamRegistry& operator=(FibStreamRegistry&&) = delete;
  std::shared_ptr<FibStreamQueue> add(
      int64_t id,
      FibStreamType type,
      const FibStreamLimits& limits,
      FibStreamQueue::CloseConnection closeConnection = {});
  void fanOut(DecisionRouteUpdate& update, const FibStreamLimits& limits);
  /* Fail existing subscriptions without closing admission for fresh ones. */
  void failAll(const folly::exception_wrapper& reason);
  /*
   * Closes admission and discards backlogs. Paused generators may not consume
   * the terminal error, so shutdown must still wait for their owners to leave.
   */
  void closeAll();
  bool waitForStreamsToEnd(std::chrono::milliseconds timeout);
  void closeExpiredConnections(
      std::chrono::steady_clock::time_point now,
      std::chrono::milliseconds gracePeriod);
  size_t openStreams() const;
  size_t subscribers(FibStreamType type) const;
  std::vector<thrift::StreamSubscriberInfo> getSubscriberInfo() const;

 private:
  std::vector<std::shared_ptr<FibStreamQueue>> queues() const;
  void remove(int64_t id);
  void updateCounters() const;
  struct State {
    folly::F14FastMap<int64_t, std::weak_ptr<FibStreamQueue>> queues;
    bool stopped{false};
  };
  folly::Synchronized<State> state_;
  folly::SaturatingSemaphore<true> streamsEnded_;
};

} // namespace openr
