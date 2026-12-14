/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/mocks/MockNetlinkFibHandler.h>

#include <algorithm>
#include <stdexcept>
#include <utility>

#include <folly/futures/Promise.h>
#include <folly/gen/Base.h>
#include <glog/logging.h>

#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/Platform_types.h>

using folly::gen::as;
using folly::gen::from;
using folly::gen::mapped;

namespace openr {
MockNetlinkFibHandler::MockNetlinkFibHandler() : startTime_(1) {
  VLOG(3) << "Building Mock NL Route Db";
}

void
MockNetlinkFibHandler::addUnicastRoute(
    int16_t, std::unique_ptr<openr::thrift::UnicastRoute> /* route */) {
  CHECK(false) << "Not implemented & not used by Open/R";
}

void
MockNetlinkFibHandler::deleteUnicastRoute(
    int16_t, std::unique_ptr<openr::thrift::IpPrefix> prefix) {
  CHECK(false) << "Not implemented & not used by Open/R";
}

void
MockNetlinkFibHandler::startUnicastObservation() {
  const std::lock_guard lock(unicastObservationMutex_);
  unicastCalls_.emplace();
  unicastObservationOverflow_ = false;
}

std::optional<MockNetlinkFibHandler::UnicastCall>
MockNetlinkFibHandler::awaitUnicastCall(std::chrono::milliseconds timeout) {
  if (timeout < std::chrono::milliseconds::zero()) {
    throw std::invalid_argument("FibService observation timeout is negative");
  }
  std::unique_lock lock(unicastObservationMutex_);
  if (!unicastCalls_) {
    throw std::logic_error("FibService observation has not started");
  }
  if (!unicastObservationCv_.wait_for(lock, timeout, [&] {
        return unicastObservationOverflow_ || !unicastCalls_->empty();
      })) {
    return std::nullopt;
  }
  if (unicastObservationOverflow_) {
    throw std::runtime_error("FibService observation buffer overflow");
  }
  auto call = std::move(unicastCalls_->front());
  unicastCalls_->pop_front();
  return call;
}

void
MockNetlinkFibHandler::recordUnicastCall(UnicastCall&& call) {
  constexpr size_t kMaxObservedCalls{64};
  {
    const std::lock_guard lock(unicastObservationMutex_);
    if (!unicastCalls_) {
      return;
    }
    if (unicastCalls_->size() == kMaxObservedCalls) {
      unicastObservationOverflow_ = true;
    } else {
      call.completedAt = std::chrono::steady_clock::now();
      unicastCalls_->push_back(std::move(call));
    }
  }
  unicastObservationCv_.notify_one();
}

void
MockNetlinkFibHandler::ensureUnicastHealthy(UnicastCall& call) {
  try {
    ensureHealthy();
  } catch (const std::runtime_error&) {
    recordUnicastCall(std::move(call));
    throw;
  }
}

void
MockNetlinkFibHandler::addUnicastRoutes(
    int16_t clientId,
    std::unique_ptr<std::vector<openr::thrift::UnicastRoute>> routes) {
  UnicastCall call{__func__, clientId, std::move(*routes), {}};
  ensureUnicastHealthy(call);

  // Acquire locks
  auto unicastRouteDb = unicastRouteDb_.wlock();
  auto dirtyPrefixes = dirtyPrefixes_.rlock();

  // Update routes
  std::vector<thrift::IpPrefix> failedPrefixes;
  for (auto const& route : call.routes) {
    auto prefix = std::make_pair(
        toIPAddress(*route.dest()->prefixAddress()),
        *route.dest()->prefixLength());

    if (dirtyPrefixes->count(prefix)) {
      failedPrefixes.emplace_back(*route.dest());
      continue;
    }

    auto newNextHops = from(*route.nextHops()) |
        mapped([](const thrift::NextHopThrift& nh) {
                         return std::make_pair(
                             nh.address()->ifName().value_or("none"),
                             toIPAddress(*nh.address()));
                       }) |
        as<folly::F14FastSet<std::pair<std::string, folly::IPAddress>>>();
    unicastRouteDb->insert_or_assign(prefix, std::move(newNextHops));
  }
  addRoutesCount_ += call.routes.size() - failedPrefixes.size();
  updateUnicastRoutesEvents_.push(folly::Unit{});
  call.accepted = failedPrefixes.empty();
  call.failedAddPrefixes = failedPrefixes;
  recordUnicastCall(std::move(call));

  // Throw FibUpdateError if applicable
  if (failedPrefixes.size()) {
    thrift::PlatformFibUpdateError error;
    error.vrf2failedAddUpdatePrefixes()->emplace(0, std::move(failedPrefixes));
    throw error;
  }
}

void
MockNetlinkFibHandler::deleteUnicastRoutes(
    int16_t clientId,
    std::unique_ptr<std::vector<openr::thrift::IpPrefix>> prefixes) {
  UnicastCall call{__func__, clientId, {}, std::move(*prefixes)};
  ensureUnicastHealthy(call);

  // Acquire locks
  auto unicastRouteDb = unicastRouteDb_.wlock();

  // Delete routes
  for (auto const& prefix : call.prefixes) {
    auto myPrefix = std::make_pair(
        toIPAddress(*prefix.prefixAddress()), *prefix.prefixLength());

    unicastRouteDb->erase(myPrefix);
  }
  delRoutesCount_ += call.prefixes.size();
  deleteUnicastRoutesEvents_.push(folly::Unit{});
  call.accepted = true;
  recordUnicastCall(std::move(call));
}

void
MockNetlinkFibHandler::syncFib(
    int16_t clientId,
    std::unique_ptr<std::vector<openr::thrift::UnicastRoute>> routes) {
  UnicastCall call{__func__, clientId, std::move(*routes), {}};
  ensureUnicastHealthy(call);

  // Acquire locks
  auto unicastRouteDb = unicastRouteDb_.wlock();
  auto dirtyPrefixes = dirtyPrefixes_.rlock();

  // Sync routes
  std::vector<thrift::IpPrefix> failedPrefixesToAdd, failedPrefixesToDelete;
  const auto stale = failedStaleSyncDelete_.withWLock(
      [](auto& target) { return std::exchange(target, std::nullopt); });
  UnicastRoutes::node_type retained;
  if (stale && std::ranges::none_of(call.routes, [&](const auto& route) {
        return toIPNetwork(*route.dest()) == *stale;
      })) {
    retained = unicastRouteDb->extract(*stale);
  }
  unicastRouteDb->clear();
  const bool restored =
      !retained.empty() && unicastRouteDb->insert(std::move(retained)).inserted;
  for (auto const& route : call.routes) {
    auto prefix = std::make_pair(
        toIPAddress(*route.dest()->prefixAddress()),
        *route.dest()->prefixLength());

    if (dirtyPrefixes->count(prefix)) {
      failedPrefixesToAdd.emplace_back(*route.dest());
      continue;
    }

    auto newNextHops = from(*route.nextHops()) |
        mapped([](const thrift::NextHopThrift& nh) {
                         return std::make_pair(
                             nh.address()->ifName().value_or("none"),
                             toIPAddress(*nh.address()));
                       }) |
        as<folly::F14FastSet<std::pair<std::string, folly::IPAddress>>>();

    unicastRouteDb->emplace(prefix, newNextHops);
  }
  if (restored && unicastRouteDb->contains(*stale)) {
    call.retainedStaleSyncDelete = toIpPrefix(*stale);
    failedPrefixesToDelete.push_back(*call.retainedStaleSyncDelete);
  }
  ++fibSyncCount_;
  syncFibEvents_.push(folly::Unit{});

  /*
   * Identify dirty prefixes that are not part of Unicast route db nor failed
   * Unicast route add. These would be the prefixes that we failed to delete
   */
  for (auto& prefix : *dirtyPrefixes) {
    auto ipPrefix = toIpPrefix(prefix);
    if (unicastRouteDb->count(prefix) ||
        std::count(
            failedPrefixesToAdd.begin(), failedPrefixesToAdd.end(), ipPrefix)) {
      continue;
    }
    failedPrefixesToDelete.emplace_back(ipPrefix);
  }
  call.accepted = failedPrefixesToAdd.empty() && failedPrefixesToDelete.empty();
  call.failedAddPrefixes = failedPrefixesToAdd;
  call.failedDeletePrefixes = failedPrefixesToDelete;
  recordUnicastCall(std::move(call));

  // Throw FibUpdateError if applicable
  if (failedPrefixesToAdd.size() || failedPrefixesToDelete.size()) {
    thrift::PlatformFibUpdateError error;
    error.vrf2failedAddUpdatePrefixes()->emplace(
        0, std::move(failedPrefixesToAdd));
    error.vrf2failedDeletePrefixes()->emplace(
        0, std::move(failedPrefixesToDelete));
    throw error;
  }
}

void
MockNetlinkFibHandler::addMplsRoutes(
    int16_t, std::unique_ptr<std::vector<openr::thrift::MplsRoute>> routes) {
  ensureHealthy();

  // Acquire locks
  auto mplsRouteDb = mplsRouteDb_.wlock();
  auto dirtyLabels = dirtyLabels_.rlock();

  // Delete routes
  std::vector<int32_t> failedLabels;
  for (auto& route : *routes) {
    // If route is marked dirty add it to exception and continue
    if (dirtyLabels->count(*route.topLabel())) {
      failedLabels.emplace_back(*route.topLabel());
      continue;
    }

    mplsRouteDb->insert_or_assign(
        *route.topLabel(), std::move(*route.nextHops()));
  }
  addMplsRoutesCount_ += routes->size() - failedLabels.size();
  updateMplsRoutesEvents_.push(folly::Unit{});

  // Throw FibUpdateError if applicable
  if (failedLabels.size()) {
    thrift::PlatformFibUpdateError error;
    error.failedAddUpdateMplsLabels() = std::move(failedLabels);
    throw error;
  }
}

void
MockNetlinkFibHandler::deleteMplsRoutes(
    int16_t, std::unique_ptr<std::vector<int32_t>> labels) {
  ensureHealthy();

  // Acquire locks
  auto mplsRouteDb = mplsRouteDb_.wlock();

  // Delete routes
  for (auto& label : *labels) {
    mplsRouteDb->erase(label);
  }
  delMplsRoutesCount_ += labels->size();
  deleteMplsRoutesEvents_.push(folly::Unit{});
}

void
MockNetlinkFibHandler::syncMplsFib(
    int16_t, std::unique_ptr<std::vector<openr::thrift::MplsRoute>> routes) {
  ensureHealthy();

  // Acquire locks
  auto mplsRouteDb = mplsRouteDb_.wlock();
  auto dirtyLabels = dirtyLabels_.rlock();

  // Sync routes
  std::vector<int32_t> failedLabelsToAdd, failedLabelsToDelete;
  mplsRouteDb->clear();
  for (auto& route : *routes) {
    // If route is marked dirty add it to exception and continue
    if (dirtyLabels->count(*route.topLabel())) {
      failedLabelsToAdd.emplace_back(*route.topLabel());
      continue;
    }

    mplsRouteDb->emplace(*route.topLabel(), std::move(*route.nextHops()));
  }
  ++fibMplsSyncCount_;
  syncMplsFibEvents_.push(folly::Unit{});

  /*
   * Identify dirty labels that are not part of MPLS route db nor of failed MPLS
   * route add. These would be the labels that we failed to delete
   */
  for (auto& label : *dirtyLabels) {
    if (mplsRouteDb->count(label) ||
        std::count(failedLabelsToAdd.begin(), failedLabelsToAdd.end(), label)) {
      continue;
    }
    failedLabelsToDelete.emplace_back(label);
  }

  // Throw FibUpdateError if applicable
  if (failedLabelsToAdd.size() || failedLabelsToDelete.size()) {
    thrift::PlatformFibUpdateError error;
    error.failedAddUpdateMplsLabels() = std::move(failedLabelsToAdd);
    error.failedDeleteMplsLabels() = std::move(failedLabelsToDelete);
    throw error;
  }
}

int64_t
MockNetlinkFibHandler::aliveSince() {
  int64_t res = 0;
  startTime_.withRLock([&](auto& startTime) { res = startTime; });
  {
    std::lock_guard<std::mutex> lock(aliveSinceMutex_);
    ++aliveSinceCallCount_;
  }
  aliveSinceCondition_.notify_all();
  return res;
}

bool
MockNetlinkFibHandler::waitForAliveSinceCalls(
    size_t count, std::chrono::milliseconds timeout) const {
  std::unique_lock<std::mutex> lock(aliveSinceMutex_);
  return aliveSinceCondition_.wait_for(
      lock, timeout, [&] { return aliveSinceCallCount_.load() >= count; });
}

void
MockNetlinkFibHandler::getRouteTableByClient(
    std::vector<openr::thrift::UnicastRoute>& routes, int16_t) {
  unicastRouteDb_.withRLock([&](auto& unicastRouteDb) {
    routes.clear();
    VLOG(2) << "MockNetlinkFibHandler: get route table by client";
    for (auto const& [prefix, nhs] : unicastRouteDb) {
      auto thriftNextHops =
          from(nhs) |
          mapped([](const std::pair<std::string, folly::IPAddress>& nextHop) {
            VLOG(2) << "mapping next-hop " << nextHop.second.str() << " dev "
                    << nextHop.first;
            thrift::NextHopThrift thriftNextHop;
            *thriftNextHop.address() = toBinaryAddress(nextHop.second);
            thriftNextHop.address()->ifName() = nextHop.first;
            return thriftNextHop;
          }) |
          as<std::vector>();

      thrift::UnicastRoute route;
      route.dest() = toIpPrefix(prefix);
      route.nextHops() = std::move(thriftNextHops);
      routes.emplace_back(std::move(route));
    }
  });
}

void
MockNetlinkFibHandler::getMplsRouteTableByClient(
    std::vector<openr::thrift::MplsRoute>& routes, int16_t) {
  mplsRouteDb_.withRLock([&](auto& mplsRouteDb) {
    routes.clear();
    for (auto const& [topLabel, nhs] : mplsRouteDb) {
      thrift::MplsRoute route;
      route.topLabel() = topLabel;
      route.nextHops() = nhs;
      routes.emplace_back(std::move(route));
    }
  });
}

void
MockNetlinkFibHandler::waitForUpdateUnicastRoutes() {
  updateUnicastRoutesEvents_.get();
};

void
MockNetlinkFibHandler::waitForDeleteUnicastRoutes() {
  deleteUnicastRoutesEvents_.get();
}

void
MockNetlinkFibHandler::waitForSyncFib() {
  syncFibEvents_.get();
}

void
MockNetlinkFibHandler::waitForUpdateMplsRoutes() {
  updateMplsRoutesEvents_.get();
};

void
MockNetlinkFibHandler::waitForDeleteMplsRoutes() {
  deleteMplsRoutesEvents_.get();
}

void
MockNetlinkFibHandler::waitForSyncMplsFib() {
  syncMplsFibEvents_.get();
}

void
MockNetlinkFibHandler::waitForUnhealthyException(size_t count) {
  while (count--) {
    unhealthyExceptionQueue_.get();
  }
}

void
MockNetlinkFibHandler::setDirtyState(
    std::vector<folly::CIDRNetwork> const& dirtyPrefixes,
    std::vector<int32_t> const& dirtyLabels) {
  auto dirtyPrefixesState = dirtyPrefixes_.wlock();
  auto dirtyLabelsState = dirtyLabels_.wlock();
  dirtyPrefixesState->clear();
  dirtyPrefixesState->insert(dirtyPrefixes.begin(), dirtyPrefixes.end());
  dirtyLabelsState->clear();
  dirtyLabelsState->insert(dirtyLabels.begin(), dirtyLabels.end());
}

void
MockNetlinkFibHandler::stop() {
  unicastRouteDb_->clear();
  mplsRouteDb_->clear();
  fibSyncCount_ = 0;
  aliveSinceCallCount_ = 0;
  addRoutesCount_ = 0;
  delRoutesCount_ = 0;
  fibMplsSyncCount_ = 0;
  addMplsRoutesCount_ = 0;
  delMplsRoutesCount_ = 0;
}

void
MockNetlinkFibHandler::restart() {
  // mimic the behavior of Fib agent get restarted
  LOG(INFO) << "Restarting fib agent";
  unicastRouteDb_->clear();
  mplsRouteDb_->clear();
  startTime_.withWLock([&](auto& startTime) {
    startTime += 1; // Always increment on restart for unique number
  });
  fibSyncCount_ = 0;
  aliveSinceCallCount_ = 0;
  addRoutesCount_ = 0;
  delRoutesCount_ = 0;
  fibMplsSyncCount_ = 0;
  addMplsRoutesCount_ = 0;
  delMplsRoutesCount_ = 0;
}

void
MockNetlinkFibHandler::ensureHealthy() {
  if (!isHealthy_) {
    unhealthyExceptionQueue_.push(folly::Unit());
    throw std::runtime_error("Handler rejects routes since it is unhealthy");
  }
}

} // namespace openr
