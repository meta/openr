/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/ctrl-server/FibStreamRegistry.h>

#include <stdexcept>

#include <thrift/lib/cpp2/TrustedServerException.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>

#include <fb303/ServiceData.h>

#include <openr/decision/RouteUpdate.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types_custom_protocol.h>
#include <openr/if/gen-cpp2/Types_types_custom_protocol.h>

namespace openr {

FibStreamRegistry::~FibStreamRegistry() {
  closeAll();
}

std::shared_ptr<FibStreamQueue>
FibStreamRegistry::add(
    int64_t id,
    FibStreamType type,
    const FibStreamLimits& limits,
    FibStreamQueue::CloseConnection closeConnection) {
  /*
   * The deleter releases admission even when Thrift never starts the generator.
   * A weak registry reference lets the queue outlive handler shutdown.
   */
  auto queue = std::shared_ptr<FibStreamQueue>(
      new FibStreamQueue(id, type, std::move(closeConnection)),
      [weak = weak_from_this(), id](auto* queue) {
        delete queue;
        if (auto registry = weak.lock()) {
          registry->remove(id);
        }
      });
  {
    auto state = state_.wlock();
    if (state->stopped) {
      throw std::runtime_error("publisher terminated");
    }
    if (state->queues.size() >= limits.maxSubscribers) {
      throw apache::thrift::TrustedServerException::appOverloadError(
          "FIB stream subscriber limit reached");
    }
    if (!state->queues.emplace(id, queue).second) {
      throw std::logic_error("duplicate FIB stream subscriber ID");
    }
  }
  updateCounters();
  return queue;
}

void
FibStreamRegistry::fanOut(
    DecisionRouteUpdate& update, const FibStreamLimits& limits) {
  /*
   * Retain the queues before releasing the registry lock. Conversion and
   * enqueueing then run without blocking subscription or cancellation.
   */
  const auto subscribers = queues();
  std::shared_ptr<const FibStreamUpdate> normal, detail;
  size_t normalBytes{0}, detailBytes{0};
  apache::thrift::CompactProtocolWriter writer;
  bool subscriberClosed{false};
  for (const auto& queue : subscribers) {
    if (queue->isClosed()) {
      continue;
    }
    auto& message = queue->type() == FibStreamType::NORMAL ? normal : detail;
    auto& bytes =
        queue->type() == FibStreamType::NORMAL ? normalBytes : detailBytes;
    if (!message) {
      if (queue->type() == FibStreamType::NORMAL) {
        auto delta = update.toThrift();
        bytes = delta.serializedSizeZC(&writer);
        message = std::make_shared<const FibStreamUpdate>(std::move(delta));
      } else {
        auto delta = update.toThriftDetail();
        bytes = delta.serializedSizeZC(&writer);
        message = std::make_shared<const FibStreamUpdate>(std::move(delta));
      }
    }
    if (!queue->push(message, bytes, limits)) {
      subscriberClosed = true;
    }
  }
  if (subscriberClosed) {
    updateCounters();
  }
}

void
FibStreamRegistry::failAll(const folly::exception_wrapper& reason) {
  for (const auto& queue : queues()) {
    queue->close(reason);
  }
  updateCounters();
}

void
FibStreamRegistry::closeAll() {
  std::vector<std::shared_ptr<FibStreamQueue>> queues;
  {
    auto state = state_.wlock();
    state->stopped = true;
    for (const auto& [_, weak] : state->queues) {
      if (auto queue = weak.lock()) {
        queues.push_back(std::move(queue));
      }
    }
    if (state->queues.empty()) {
      streamsEnded_.post();
    }
  }
  for (const auto& queue : queues) {
    queue->close(
        folly::make_exception_wrapper<std::runtime_error>(
            "publisher terminated"));
  }
  updateCounters();
}

void
FibStreamRegistry::remove(int64_t id) {
  {
    auto state = state_.wlock();
    /*
     * A rejected add() also runs its deleter. Only remove an expired entry:
     * rejecting a duplicate ID must not erase the original live subscriber.
     */
    if (auto it = state->queues.find(id);
        it != state->queues.end() && it->second.expired()) {
      state->queues.erase(it);
    }
    if (state->stopped && state->queues.empty()) {
      streamsEnded_.post();
    }
  }
  updateCounters();
}

bool
FibStreamRegistry::waitForStreamsToEnd(std::chrono::milliseconds timeout) {
  return streamsEnded_.try_wait_for(timeout);
}

void
FibStreamRegistry::closeExpiredConnections(
    std::chrono::steady_clock::time_point now,
    std::chrono::milliseconds gracePeriod) {
  for (const auto& queue : queues()) {
    if (auto close = queue->takeExpiredCloseConnection(now, gracePeriod)) {
      close(queue);
    }
  }
}

size_t
FibStreamRegistry::openStreams() const {
  return queues().size();
}

size_t
FibStreamRegistry::subscribers(FibStreamType type) const {
  size_t count{0};
  for (const auto& queue : queues()) {
    if (queue->type() == type && !queue->isClosed()) {
      ++count;
    }
  }
  return count;
}

std::vector<thrift::StreamSubscriberInfo>
FibStreamRegistry::getSubscriberInfo() const {
  std::vector<thrift::StreamSubscriberInfo> info;
  for (const auto& queue : queues()) {
    if (queue->type() == FibStreamType::DETAIL && !queue->isClosed()) {
      info.push_back(queue->getSubscriberInfo());
    }
  }
  return info;
}

std::vector<std::shared_ptr<FibStreamQueue>>
FibStreamRegistry::queues() const {
  /*
   * Keep every locked weak reference until after the registry lock is released.
   * Its last owner can run remove(), which needs the same lock exclusively.
   */
  std::vector<std::shared_ptr<FibStreamQueue>> result;
  auto state = state_.rlock();
  for (const auto& [_, weak] : state->queues) {
    if (auto queue = weak.lock()) {
      result.push_back(std::move(queue));
    }
  }
  return result;
}

void
FibStreamRegistry::updateCounters() const {
  /*
   * Declaration order releases the lock before these temporary owners. Their
   * deleters may re-enter remove() when cancellation drops the generator owner.
   */
  std::vector<std::shared_ptr<FibStreamQueue>> owners;
  auto state = state_.rlock();
  size_t normal{0}, detail{0};
  for (const auto& [_, weak] : state->queues) {
    if (auto queue = weak.lock()) {
      if (!queue->isClosed()) {
        ++(queue->type() == FibStreamType::NORMAL ? normal : detail);
      }
      owners.push_back(std::move(queue));
    }
  }
  facebook::fb303::fbData->setCounter("subscribers.fib", normal);
  facebook::fb303::fbData->setCounter("subscribers.fibDetail", detail);
}

} // namespace openr
