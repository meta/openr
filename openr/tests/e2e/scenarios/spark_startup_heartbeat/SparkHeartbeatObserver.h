/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <mutex>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/if/gen-cpp2/Types_types.h>

namespace openr::e2e {

class SparkHeartbeatObserver final {
 public:
  using Clock = std::chrono::steady_clock;

  struct Heartbeat {
    Clock::time_point receivedAt;
    std::int64_t sequence;
    bool holdAdjacency;
  };

  explicit SparkHeartbeatObserver(std::string node) : node_{std::move(node)} {}

  void
  onPacket(const std::string& bytes) {
    const auto arrived = Clock::now();
    const auto packet = apache::thrift::CompactSerializer::deserialize<
        thrift::SparkHelloPacket>(bytes);
    auto msg = packet.heartbeatMsg();
    if (!msg || *msg->nodeName() != node_) {
      return;
    }
    {
      const std::lock_guard lock(mutex_);
      if (heartbeats_.size() == 64) {
        overflow_ = true;
      } else {
        heartbeats_.push_back({arrived, *msg->seqNum(), *msg->holdAdjacency()});
      }
    }
    ready_.notify_one();
  }

  std::optional<Heartbeat>
  next(Clock::time_point deadline) {
    std::unique_lock lock(mutex_);
    if (!ready_.wait_until(lock, deadline, [&] {
          return overflow_ || !heartbeats_.empty();
        })) {
      return std::nullopt;
    }
    if (overflow_) {
      throw std::runtime_error("Spark heartbeat observation buffer overflow");
    }
    const auto heartbeat = heartbeats_.front();
    heartbeats_.pop_front();
    return heartbeat;
  }

 private:
  std::string node_;
  std::mutex mutex_;
  std::condition_variable ready_;
  std::deque<Heartbeat> heartbeats_;
  bool overflow_{false};
};

} // namespace openr::e2e
