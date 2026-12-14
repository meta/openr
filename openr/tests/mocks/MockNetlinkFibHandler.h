/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <mutex>
#include <optional>
#include <string_view>
#include <vector>

#include <folly/IPAddress.h>

#include <openr/if/gen-cpp2/FibService.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/messaging/Queue.h>

namespace openr {

// nextHop => local interface and nextHop IP.
using NextHops = folly::F14FastSet<std::pair<std::string, folly::IPAddress>>;

// Route => prefix and its possible nextHops
using UnicastRoutes = std::unordered_map<folly::CIDRNetwork, NextHops>;

/**
 * This class implements Netlink Platform thrift interface for programming
 * NetlinkEvent Publisher as well as Fib Service on linux platform.
 */

class MockNetlinkFibHandler final : public thrift::FibServiceSvIf {
 public:
  struct UnicastCall {
    std::string_view method;
    int16_t clientId;
    std::vector<thrift::UnicastRoute> routes;
    std::vector<thrift::IpPrefix> prefixes;
    bool accepted{false};
    std::vector<thrift::IpPrefix> failedAddPrefixes{};
    std::vector<thrift::IpPrefix> failedDeletePrefixes{};
    std::optional<thrift::IpPrefix> retainedStaleSyncDelete{};
    std::chrono::steady_clock::time_point completedAt{};
  };

  void startUnicastObservation();
  std::optional<UnicastCall> awaitUnicastCall(
      std::chrono::milliseconds timeout);

  MockNetlinkFibHandler();

  ~MockNetlinkFibHandler() override = default;

  MockNetlinkFibHandler(const MockNetlinkFibHandler&) = delete;
  MockNetlinkFibHandler& operator=(const MockNetlinkFibHandler&) = delete;

  void addUnicastRoute(
      int16_t clientId,
      std::unique_ptr<openr::thrift::UnicastRoute> route) override;

  void deleteUnicastRoute(
      int16_t clientId,
      std::unique_ptr<openr::thrift::IpPrefix> prefix) override;

  void addUnicastRoutes(
      int16_t clientId,
      std::unique_ptr<std::vector<openr::thrift::UnicastRoute>> routes)
      override;

  void deleteUnicastRoutes(
      int16_t clientId,
      std::unique_ptr<std::vector<openr::thrift::IpPrefix>> prefixes) override;

  void syncFib(
      int16_t clientId,
      std::unique_ptr<std::vector<openr::thrift::UnicastRoute>> routes)
      override;

  void addMplsRoutes(
      int16_t clientId,
      std::unique_ptr<std::vector<openr::thrift::MplsRoute>> routes) override;

  void deleteMplsRoutes(
      int16_t clientId, std::unique_ptr<std::vector<int32_t>> labels) override;

  void syncMplsFib(
      int16_t clientId,
      std::unique_ptr<std::vector<openr::thrift::MplsRoute>> routes) override;

  // Wait for adding/deleting routes to complete
  void waitForUpdateUnicastRoutes();
  void waitForDeleteUnicastRoutes();
  void waitForSyncFib();
  void waitForUpdateMplsRoutes();
  void waitForDeleteMplsRoutes();
  void waitForSyncMplsFib();
  void waitForUnhealthyException(size_t count = 1);

  int64_t aliveSince() override;
  size_t
  getAliveSinceCallCount() const {
    return aliveSinceCallCount_.load();
  }
  bool waitForAliveSinceCalls(
      size_t count, std::chrono::milliseconds timeout) const;

  void getRouteTableByClient(
      std::vector<openr::thrift::UnicastRoute>& routes,
      int16_t clientId) override;

  void getMplsRouteTableByClient(
      std::vector<::openr::thrift::MplsRoute>& routes,
      int16_t clientId) override;

  size_t
  getFibSyncCount() {
    return fibSyncCount_;
  }
  size_t
  getAddRoutesCount() {
    return addRoutesCount_;
  }

  size_t
  getDelRoutesCount() {
    return delRoutesCount_;
  }
  size_t
  getFibMplsSyncCount() {
    return fibMplsSyncCount_;
  }
  size_t
  getAddMplsRoutesCount() {
    return addMplsRoutesCount_;
  }
  size_t
  getDelMplsRoutesCount() {
    return delMplsRoutesCount_;
  }

  void
  setHandlerHealthyState(bool isHealthy) {
    isHealthy_ = isHealthy;
  }

  /**
   * Marks following prefixes as dirty. This means any subsequent updates about
   * these prefixes would fail to program. Deletion may succeed.
   */
  void setDirtyState(
      std::vector<folly::CIDRNetwork> const& dirtyPrefixes,
      std::vector<int32_t> const& dirtyLabels);

  void
  failNextStaleSyncDelete(const folly::CIDRNetwork& prefix) {
    *failedStaleSyncDelete_.wlock() = prefix;
  }

  void stop();

  void restart();

 private:
  void ensureUnicastHealthy(UnicastCall& call);
  void recordUnicastCall(UnicastCall&& call);

  std::mutex unicastObservationMutex_;
  std::condition_variable unicastObservationCv_;
  std::optional<std::deque<UnicastCall>> unicastCalls_;
  bool unicastObservationOverflow_{false};

  // Make sure the FibHandler is in healthy state. Else throw exception
  void ensureHealthy();

  // Time when service started, in number of seconds, since epoch
  folly::Synchronized<int64_t> startTime_{0};

  // Abstract route Db to hide kernel level routing details from Fib
  folly::ImplicitSynchronized<UnicastRoutes> unicastRouteDb_{};

  // Mpls Route db
  folly::ImplicitSynchronized<
      std::unordered_map<int32_t, std::vector<thrift::NextHopThrift>>>
      mplsRouteDb_;

  // Dirty prefixes & labels in HW, and also won't be accepted from clients
  folly::Synchronized<folly::F14FastSet<folly::CIDRNetwork>> dirtyPrefixes_;
  folly::Synchronized<folly::F14FastSet<int32_t>> dirtyLabels_;
  folly::Synchronized<std::optional<folly::CIDRNetwork>> failedStaleSyncDelete_;

  // Stats
  std::atomic<size_t> fibSyncCount_{0};
  std::atomic<size_t> aliveSinceCallCount_{0};
  mutable std::mutex aliveSinceMutex_;
  mutable std::condition_variable aliveSinceCondition_;
  std::atomic<size_t> addRoutesCount_{0};
  std::atomic<size_t> delRoutesCount_{0};
  std::atomic<size_t> fibMplsSyncCount_{0};
  std::atomic<size_t> addMplsRoutesCount_{0};
  std::atomic<size_t> delMplsRoutesCount_{0};
  std::atomic<bool> isHealthy_{true};

  messaging::RWQueue<folly::Unit> updateUnicastRoutesEvents_;
  messaging::RWQueue<folly::Unit> deleteUnicastRoutesEvents_;
  messaging::RWQueue<folly::Unit> syncFibEvents_;
  messaging::RWQueue<folly::Unit> updateMplsRoutesEvents_;
  messaging::RWQueue<folly::Unit> deleteMplsRoutesEvents_;
  messaging::RWQueue<folly::Unit> syncMplsFibEvents_;

  /*
   * We use queue for signalling & waiting for unhealthy exceptions as it can
   * be repetitive
   */
  messaging::RWQueue<folly::Unit> unhealthyExceptionQueue_;
};

} // namespace openr
