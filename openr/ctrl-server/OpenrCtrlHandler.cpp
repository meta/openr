/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/ctrl-server/OpenrCtrlHandler.h>
#include <re2/re2.h>

#include <filesystem>
#include <optional>
namespace fs = std::filesystem;

#include <folly/ExceptionString.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/TrustedServerException.h>
#include <thrift/lib/cpp2/server/IOWorkerContext.h>

#include <openr/common/Constants.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/OpenrProfiler.h>
#include <openr/common/Util.h>
#include <openr/dispatcher/PublicationCoalescer.h>
#include <openr/kvstore/KvStoreUtil.h>
#include <openr/monitor/LogSample.h>

namespace fb303 = facebook::fb303;

namespace openr {
namespace {

constexpr auto kKvStoreNotInitializedError = "KvStore is not initialized";
// At most one admission-reject warning per interval.
constexpr int64_t kKvStoreStreamRejectLogIntervalMs{10'000};
constexpr int64_t kFibStreamRejectLogIntervalMs{10'000};

// KvStore stream subscriptions after stop() fail with this error.
constexpr std::string_view kKvStoreStreamStoppedError{"publisher terminated"};

std::unique_ptr<std::vector<thrift::UnicastRouteDetail>>
toUnicastRouteDetails(
    const folly::F14FastMap<folly::CIDRNetwork, RibUnicastEntry>& routes) {
  auto details = std::make_unique<std::vector<thrift::UnicastRouteDetail>>();
  details->reserve(routes.size());
  for (const auto& [_, route] : routes) {
    details->emplace_back(route.toThriftDetail());
  }
  return details;
}

} // namespace

OpenrCtrlHandler::OpenrCtrlHandler(
    const std::string& nodeName,
    const folly::F14FastSet<std::string>& acceptablePeerCommonNames,
    OpenrEventBase* ctrlEvb,
    Decision* decision,
    Fib* fib,
    KvStore<thrift::OpenrCtrlCppAsyncClient>* kvStore,
    LinkMonitor* linkMonitor,
    Monitor* monitor,
    PersistentStore* configStore,
    PrefixManager* prefixManager,
    Spark* spark,
    std::shared_ptr<const Config> config,
    Dispatcher* dispatcher)
    : fb303::BaseService("openr"),
      nodeName_(nodeName),
      acceptablePeerCommonNames_(acceptablePeerCommonNames),
      ctrlEvb_(ctrlEvb),
      decision_(decision),
      fib_(fib),
      kvStore_(kvStore),
      linkMonitor_(linkMonitor),
      monitor_(monitor),
      configStore_(configStore),
      prefixManager_(prefixManager),
      spark_(spark),
      config_(config),
      dispatcher_(dispatcher) {
  /*
   * We expect ctrl-evb not be running otherwise adding fiber task is not
   * thread safe.
   */
  CHECK_NOTNULL(ctrlEvb);
  CHECK(!ctrlEvb->isRunning());

  if (kvStore_) {
    // Add fiber task to receive publication from Dispatcher
    CHECK_NOTNULL(dispatcher_);
    /*
     * This reader is unfiltered, so unlike every other Dispatcher subscriber
     * it also receives TTL refreshes -- making it the largest contributor to
     * dispatcherQueue's backlog when the ctrl-evb falls behind. Keyed
     * suppression bounds that backlog to one pending element per area.
     *
     * Gated by the enable_openr_queue_coalescing config knob (off by default).
     * ATTN: config_ is nullable -- embedders and tests construct this handler
     * without a Config -- so fall back to that disabled default.
     */
    std::optional<messaging::StateSuppressionPolicy<KvStorePublication>>
        suppressionPolicy = std::nullopt;
    if (config_ && config_->isQueueCoalescingEnabled()) {
      suppressionPolicy = getKvStorePublicationSuppressionPolicy();
    }
    auto taskFutureKvStore = ctrlEvb->addFiberTaskFuture(
        [q = dispatcher_->getReader(
             {} /* prefixes */, "openrCtrl", std::move(suppressionPolicy)),
         this]() mutable noexcept {
          XLOG(INFO, "Starting Dispatcher updates processing fiber");
          while (true) {
            auto maybePub = q.get(); // perform read
            XLOG(DBG2, "Received publication from Dispatcher");
            if (maybePub.hasError()) {
              XLOG(
                  INFO, "Terminating Dispatcher publications processing fiber");
              break;
            }

            folly::variant_match(
                std::move(maybePub).value(),
                [this](thrift::Publication&& pub) {
                  processPublication(std::move(pub));
                },
                [](thrift::InitializationEvent&&) {
                  // skip the processing of initialization event
                });
          }
          XLOG(INFO, "Dispatcher updates processing fiber stopped");
        });

    workers_.push_back(std::move(taskFutureKvStore));
  }

  // Add fiber task to receive fib streaming
  if (fib_) {
    *fibUpdatesReader_.wlock() = makeFibUpdatesReader();
    auto taskFutureFib = ctrlEvb->addFiberTaskFuture([this]() mutable noexcept {
      XLOG(INFO, "Starting Fib updates processing fiber");
      while (true) {
        auto q = fibUpdatesReader_.rlock()->value();
        auto maybeUpdate = q.get(); // perform read
        XLOG(DBG2, "Received DecisionRouteUpdate from Fib");
        const auto inputError = maybeUpdate.hasError()
            ? std::optional{maybeUpdate.error()}
            : q.getError();
        if (inputError) {
          if (recoverFibUpdatesReader(*inputError)) {
            continue;
          }
          XLOG(INFO, "Terminating Fib RouteDatabaseDelta processing fiber");
          break;
        }

        if (isKvStoreStreamLimitsEnabled()) {
          fibStreams_->fanOut(maybeUpdate.value(), fibStreamLimits_);
          continue;
        }

        // Publish the update to all active streams
        fibPublishers_.withWLock([&maybeUpdate](auto& fibPublishers) {
          if (fibPublishers.size()) {
            const auto fibUpdate = maybeUpdate.value().toThrift();
            for (auto& fibPublisher : fibPublishers) {
              fibPublisher.second.next(fibUpdate);
            }
          }
        });

        // Publish the detailed update to all active streams
        fibDetailSubscribers_.withWLock([&maybeUpdate](auto& fibSubscribers) {
          if (fibSubscribers.size()) {
            const auto fibUpdateDetail = maybeUpdate.value().toThriftDetail();
            for (auto& fibSubscriber : fibSubscribers) {
              fibSubscriber.second.total_messages++;
              fibSubscriber.second.last_message_time =
                  std::chrono::system_clock::now();
              fibSubscriber.second.publisher->next(fibUpdateDetail);
            }
          }
        });
      }
      XLOG(INFO, "Fib updates processing fiber stopped");
    });

    workers_.push_back(std::move(taskFutureFib));
  }

  if (isKvStoreStreamLimitsEnabled()) {
    kvStoreStreamStatsTimer_ =
        folly::AsyncTimeout::make(*ctrlEvb->getEvb(), [this]() noexcept {
          onKvStoreStreamStatsTimeout();
        });
    // Safe off the event base thread: the event base does not run yet.
    kvStoreStreamStatsTimer_->scheduleTimeout(
        Constants::kKvStoreStreamStatsInterval);
  }
}

messaging::RQueue<DecisionRouteUpdate>
OpenrCtrlHandler::makeFibUpdatesReader() const {
  return isKvStoreStreamLimitsEnabled()
      ? fib_->getFibUpdatesReader(
            Constants::kFibStreamQueueMaxBytes,
            Constants::kFibStreamQueueMaxMessages)
      : fib_->getFibUpdatesReader();
}

bool
OpenrCtrlHandler::recoverFibUpdatesReader(messaging::QueueError queueError) {
  if (queueError != messaging::QueueError::QUEUE_OVERFLOW) {
    return false;
  }
  auto reader = fibUpdatesReader_.wlock();
  if (stopping_) {
    return false;
  }
  fibStreams_->failAll(
      folly::make_exception_wrapper<std::runtime_error>(
          "FIB control-handler backlog exceeded; fetch a new snapshot and resubscribe"));
  try {
    *reader = makeFibUpdatesReader();
  } catch (const std::runtime_error& error) {
    XLOGF(DBG1, "FIB updates queue closed during recovery: {}", error.what());
    return false;
  }
  fb303::fbData->addStatValue(
      "subscribers.fib.input_overflows", 1, fb303::COUNT);
  return true;
}

OpenrCtrlHandler::~OpenrCtrlHandler() {
  stop();

  folly::collectAll(workers_.begin(), workers_.end()).get();
  XLOG(INFO, "[Exit] Successfully stopped OpenrCtrlHandler.");
}

void
OpenrCtrlHandler::stop() {
  stopping_ = true;
  if (kvStoreStreamStatsTimer_) {
    /*
     * The timer belongs to the ctrl event base: cancel it there. Runs inline
     * when the event base does not run (yet, or any more). The callback does
     * not reschedule once stopping_ is set.
     */
    ctrlEvb_->getEvb()->runImmediatelyOrRunInEventBaseThreadAndWait(
        [this]() { kvStoreStreamStatsTimer_->cancelTimeout(); });
  }
  completePendingLongPollReqs();
  closeKvStorePublishers();
  if (isKvStoreStreamLimitsEnabled()) {
    kvStoreStreams_->closeAll(
        folly::make_exception_wrapper<std::runtime_error>(
            "publisher terminated"));
    fibStreams_->closeAll();
  }
  closeFibPublishers();
  closeFibDetailSubscribers();
}

bool
OpenrCtrlHandler::waitForKvStoreStreamsToEnd(
    std::chrono::milliseconds timeout) {
  return !isKvStoreStreamLimitsEnabled() ||
      kvStoreStreams_->waitForStreamsToEnd(timeout);
}

bool
OpenrCtrlHandler::waitForFibStreamsToEnd(std::chrono::milliseconds timeout) {
  return !isKvStoreStreamLimitsEnabled() ||
      fibStreams_->waitForStreamsToEnd(timeout);
}

void
OpenrCtrlHandler::completePendingLongPollReqs() {
  size_t numReqs{0};
  longPollReqs_.withWLock([&](auto& longPollReqs) {
    for (auto& areaReqs : longPollReqs) {
      for (auto& entry : areaReqs.second) {
        /*
         * A parked long-poll stays an in-flight Thrift request until its
         * promise is fulfilled; only then is the response sent. At shutdown
         * the publications that normally fulfill it have stopped, so fulfill
         * it here (false: no adjacency change seen, the client polls again).
         * Otherwise the server waits workers_join_timeout (e.g. 4s) to drain
         * it and then aborts.
         */
        entry.second.first.setValue(false);
        ++numReqs;
      }
    }
    longPollReqs.clear();
  });
  XLOGF(INFO, "[Exit] Completed {} pending long-poll request(s).", numReqs);
}

/*
 * NOTE: We're intentionally creating list of publishers to and then invoke
 * `complete()` on them.
 * Reason => `complete()` returns only when callback `onComplete` associated
 * with publisher returns. Since we acquire lock within `onComplete` callback,
 * we will run into the deadlock if `complete()` is invoked within
 * SYNCHRONIZED block
 */
void
OpenrCtrlHandler::closeKvStorePublishers() {
  std::vector<std::unique_ptr<KvStorePublisher>> publishers;
  kvStorePublishers_.withWLock([&](auto& kvStorePublishers_) {
    for (auto& [_, publisher] : kvStorePublishers_) {
      publishers.emplace_back(std::move(publisher));
    }
  });
  XLOGF(
      INFO,
      "[Exit] Terminating {} active KvStore snoop stream(s).",
      publishers.size());
  for (auto& publisher : publishers) {
    /*
     * We have to send an exception as part of the completion, otherwise
     * thrift doesn't seem to notify the peer of the shutdown
     */
    publisher->complete(
        folly::make_exception_wrapper<std::runtime_error>(
            "publisher terminated"));
  }
}

// Refer to note on top of closeKvStorePublishers
void
OpenrCtrlHandler::closeFibPublishers() {
  std::vector<apache::thrift::ServerStreamPublisher<thrift::RouteDatabaseDelta>>
      fibPublishers_close;
  fibPublishers_.withWLock([&fibPublishers_close](auto& fibPublishers) {
    for (auto& [_, fibPublisher] : fibPublishers) {
      fibPublishers_close.emplace_back(std::move(fibPublisher));
    }
  });
  XLOGF(
      INFO,
      "[Exit] Terminating {} active Fib snoop stream(s).",
      fibPublishers_close.size());
  for (auto& fibPublisher : fibPublishers_close) {
    std::move(fibPublisher).complete();
  }
}

// Refer to note on top of closeKvStorePublishers
void
OpenrCtrlHandler::closeFibDetailSubscribers() {
  std::vector<FibStreamSubscriber> subscribers;
  fibDetailSubscribers_.withWLock([&subscribers](auto& fibDetailSubscribers) {
    for (auto& [_, subscriber] : fibDetailSubscribers) {
      subscribers.emplace_back(std::move(subscriber));
    }
  });
  XLOGF(
      INFO,
      "[Exit] Terminating {} active Fib detail snoop stream(s).",
      subscribers.size());
  for (auto& subscriber : subscribers) {
    std::move(*subscriber.publisher).complete();
  }
}

void
OpenrCtrlHandler::processPublication(thrift::Publication&& pub) {
  // publish via KvStorePublisher
  kvStorePublishers_.withWLock([&](auto& kvStorePublishers_) {
    for (auto& [_, publisher] : kvStorePublishers_) {
      publisher->last_message_time_ = std::chrono::system_clock::now();
      publisher->total_messages_++;
      publisher->publish(pub);
    }
  });
  if (isKvStoreStreamLimitsEnabled()) {
    kvStoreStreams_->fanOut(pub, kvStoreStreamLimits_.copy());
  }

  // check if any of KeyVal has 'adj' update
  bool isAdjChanged = false;
  for (auto& [key, val] : *pub.keyVals()) {
    /*
     * check if we have any value update.
     * Ttl refreshing won't update any value.
     */
    if (!val.value().has_value()) {
      continue;
    }

    // "adj:*" key has changed. Update local collection
    if (key.find(Constants::kAdjDbMarker.toString()) == 0) {
      XLOGF(DBG3, "Adj key: {} change received", key);
      isAdjChanged = true;
      break;
    }
  }

  if (isAdjChanged) {
    /*
     * thrift::Publication contains "adj:*" key change.
     * Clean ALL pending promises
     */
    longPollReqs_.withWLock([&](auto& longPollReqs) {
      for (auto& [_, req] : longPollReqs[*pub.area()]) {
        auto& p = req.first; // get the promise
        p.setValue(true);
      }
      longPollReqs.clear();
    });
  } else {
    longPollReqs_.withWLock([&](auto& longPollReqs) {
      auto now = getUnixTimeStampMs();
      std::vector<int64_t> reqsToClean;
      reqsToClean.reserve((longPollReqs[*pub.area()]).size());
      for (auto& [clientId, req] : longPollReqs[*pub.area()]) {
        auto& p = req.first;
        auto& timeStamp = req.second;
        if (now - timeStamp >= Constants::kLongPollReqHoldTime.count()) {
          XLOGF(
              INFO,
              "Elapsed time: {} is over hold limit: {}",
              now - timeStamp,
              Constants::kLongPollReqHoldTime.count());
          reqsToClean.emplace_back(clientId);
          p.setValue(false);
        }
      }

      // cleanup expired requests since no ADJ change observed
      for (auto& clientId : reqsToClean) {
        longPollReqs[*pub.area()].erase(clientId);
      }
    });
  }
}

void
OpenrCtrlHandler::authorizeConnection() {
  auto connContext = getConnectionContext()->getConnectionContext();
  auto peerCommonName = connContext->getPeerCommonName();
  auto peerAddr = connContext->getPeerAddress();

  // We legitely accepts all connections (secure/non-secure) from localhost
  if (peerAddr->isLoopbackAddress()) {
    return;
  }

  if (peerCommonName.empty() || acceptablePeerCommonNames_.empty()) {
    /*
     * for now, we will allow non-secure connections, but lets log the event so
     * we know how often this is happening.
     */
    LogSample sample{};

    sample.addString(
        "event",
        peerCommonName.empty() ? "UNENCRYPTED_CTRL_CONNECTION"
                               : "UNRESTRICTED_AUTHORIZATION");
    sample.addString("node_name", nodeName_);
    sample.addString(
        "peer_address", connContext->getPeerAddress()->getAddressStr());
    sample.addString("peer_common_name", peerCommonName);

    XLOGF(INFO, "Authorizing request with issues: {}", sample.toJson());
    return;
  }

  if (!acceptablePeerCommonNames_.count(peerCommonName)) {
    throw thrift::OpenrError(
        fmt::format("Peer name {} is unacceptable", peerCommonName));
  }
}

fb303::cpp2::fb303_status
OpenrCtrlHandler::getStatus() {
  return fb303::cpp2::fb303_status::ALIVE;
}

void
OpenrCtrlHandler::getEventLogs(std::vector<::std::string>& _return) {
  if (!monitor_) {
    return;
  }
  auto recentEventLogs = monitor_->getRecentEventLogs();
  for (auto const& log : recentEventLogs) {
    _return.emplace_back(log);
  }
}

void
OpenrCtrlHandler::getCounters(std::map<std::string, int64_t>& _return) {
  BaseService::getCounters(_return);
}

void
OpenrCtrlHandler::getRegexCounters(
    std::map<std::string, int64_t>& _return,
    std::unique_ptr<std::string> regex) {
  // Compile regex
  re2::RE2 compiledRegex(*regex);
  if (!compiledRegex.ok()) {
    return;
  }

  // Get all counters
  std::map<std::string, int64_t> counters;
  getCounters(counters);

  // Filter counters
  for (auto const& kv : counters) {
    if (RE2::PartialMatch(kv.first, compiledRegex)) {
      _return.emplace(kv);
    }
  }
}

void
OpenrCtrlHandler::getSelectedCounters(
    std::map<std::string, int64_t>& _return,
    std::unique_ptr<std::vector<std::string>> keys) {
  // Get all counters
  std::map<std::string, int64_t> counters;
  getCounters(counters);

  // Filter counters
  for (auto const& key : *keys) {
    auto it = counters.find(key);
    if (it != counters.end()) {
      _return.emplace(*it);
    }
  }
}

int64_t
OpenrCtrlHandler::getCounter(std::unique_ptr<std::string> key) {
  return BaseService::getCounter(std::move(key));
}

folly::coro::movable_task<std::unique_ptr<std::string>>
OpenrCtrlHandler::co_getMyNodeName() {
  co_return folly::copy_to_unique_ptr(nodeName_);
}

void
OpenrCtrlHandler::getOpenrVersion(thrift::OpenrVersions& _openrVersion) {
  _openrVersion.version() = Constants::kOpenrVersion;
  _openrVersion.lowestSupportedVersion() = Constants::kOpenrSupportedVersion;
}

void
OpenrCtrlHandler::getBuildInfo(thrift::BuildInfo& _buildInfo) {
  _buildInfo = getBuildInfoThrift();
}

// validate config
void
OpenrCtrlHandler::dryrunConfig(
    std::string& _return, std::unique_ptr<std::string> file) {
  if (!file) {
    throw thrift::OpenrError("Dereference nullptr for config file");
  }

  // check if the config file exists and readable
  const auto& fileName = *file;
  if (!fs::exists(fileName)) {
    throw thrift::OpenrError(
        fmt::format("Config file doesn't exist: {}", fileName));
  }

  try {
    // Create policy manager using new config file
    auto config = Config(fileName);
    _return = config.getRunningConfig();
  } catch (const std::exception& ex) {
    throw thrift::OpenrError(ex.what());
  }
}

void
OpenrCtrlHandler::getRunningConfig(std::string& _return) {
  _return = config_->getRunningConfig();
}

void
OpenrCtrlHandler::getRunningConfigThrift(thrift::OpenrConfig& _config) {
  _config = config_->getConfig();
}

// validate config
folly::SemiFuture<std::unique_ptr<thrift::OpenrDrainState>>
OpenrCtrlHandler::semifuture_getDrainState(
    std::unique_ptr<std::string> nodeName) {
  /*
   * Open/R does not have a dedicated config to differentiate undrain or drain
   * config. It is the LSDB state to indicate if node is drained or not.
   */
  CHECK_NOTNULL(decision_);
  return decision_->getDecisionDrainState(*nodeName);
}

void
OpenrCtrlHandler::getInitializationEvents(
    std::map<thrift::InitializationEvent, int64_t>& _return) {
  for (int eventInt = int(thrift::InitializationEvent::INITIALIZING);
       eventInt <= int(thrift::InitializationEvent::INITIALIZED);
       ++eventInt) {
    auto event = static_cast<thrift::InitializationEvent>(eventInt);

    // The fb303 counter is set in function logInitializationEvent().
    auto counterKey = fmt::format(
        Constants::kInitEventCounterFormat,
        apache::thrift::util::enumNameSafe(event));
    if (fb303::fbData->hasCounter(counterKey)) {
      _return[event] = fb303::fbData->getCounter(counterKey);
    }
  }
}

bool
OpenrCtrlHandler::initializationConverged() {
  // The fb303 counter is set in function logInitializationEvent().
  auto convergenceKey = fmt::format(
      Constants::kInitEventCounterFormat,
      apache::thrift::util::enumNameSafe(
          thrift::InitializationEvent::INITIALIZED));
  return fb303::fbData->hasCounter(convergenceKey);
}

int64_t
OpenrCtrlHandler::getInitializationDurationMs() {
  // The fb303 counter is set in function logInitializationEvent().
  auto convergenceKey = fmt::format(
      Constants::kInitEventCounterFormat,
      apache::thrift::util::enumNameSafe(
          thrift::InitializationEvent::INITIALIZED));
  // Throw std::invalid_argument exception if convergenceKey does not exist.
  return fb303::fbData->getCounter(convergenceKey);
}

std::unique_ptr<std::string>
OpenrCtrlHandler::getSingleAreaOrThrow() {
  fb303::fbData->addStatValue(
      Constants::kGetSingleAreaCounter, 1, fb303::COUNT);
  auto const& areas = config_->getAreas();
  if (1 != areas.size()) {
    throw thrift::OpenrError(
        "Iterface requires node to be confgiured with exactly one area");
  }
  return std::make_unique<std::string>(areas.begin()->first);
}

/*
 *
 * PrefixManager APIs
 *
 */
folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_advertisePrefixes(
    std::unique_ptr<std::vector<thrift::PrefixEntry>> prefixes) {
  CHECK(prefixManager_);
  return prefixManager_->advertisePrefixes(std::move(*prefixes))
      .defer([](folly::Try<bool>&&) { return folly::Unit(); });
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_withdrawPrefixes(
    std::unique_ptr<std::vector<thrift::PrefixEntry>> prefixes) {
  CHECK(prefixManager_);
  return prefixManager_->withdrawPrefixes(std::move(*prefixes))
      .defer([](folly::Try<bool>&&) { return folly::Unit(); });
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_withdrawPrefixesByType(
    thrift::PrefixType prefixType) {
  CHECK(prefixManager_);
  return prefixManager_->withdrawPrefixesByType(prefixType)
      .defer([](folly::Try<bool>&&) { return folly::Unit(); });
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_syncPrefixesByType(
    thrift::PrefixType prefixType,
    std::unique_ptr<std::vector<thrift::PrefixEntry>> prefixes) {
  CHECK(prefixManager_);
  return prefixManager_->syncPrefixesByType(prefixType, std::move(*prefixes))
      .defer([](folly::Try<bool>&&) { return folly::Unit(); });
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::PrefixEntry>>>
OpenrCtrlHandler::semifuture_getPrefixes() {
  CHECK(prefixManager_);
  return prefixManager_->getPrefixes();
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::PrefixEntry>>>
OpenrCtrlHandler::semifuture_getPrefixesByType(thrift::PrefixType prefixType) {
  CHECK(prefixManager_);
  return prefixManager_->getPrefixesByType(prefixType);
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRouteDetail>>>
OpenrCtrlHandler::semifuture_getAdvertisedRoutes() {
  auto filter = std::make_unique<thrift::AdvertisedRouteFilter>();
  return semifuture_getAdvertisedRoutesFiltered(std::move(filter));
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRouteDetail>>>
OpenrCtrlHandler::semifuture_getAdvertisedRoutesFiltered(
    std::unique_ptr<thrift::AdvertisedRouteFilter> filter) {
  CHECK(prefixManager_);
  return prefixManager_->getAdvertisedRoutesFiltered(std::move(*filter));
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::OriginatedPrefixEntry>>>
OpenrCtrlHandler::semifuture_getOriginatedPrefixes() {
  CHECK(prefixManager_);
  return prefixManager_->getOriginatedPrefixes();
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRoute>>>
OpenrCtrlHandler::semifuture_getAreaAdvertisedRoutes(
    std::unique_ptr<std::string> areaName,
    thrift::RouteFilterType routeFilterType) {
  auto filter = std::make_unique<thrift::AdvertisedRouteFilter>();
  return semifuture_getAreaAdvertisedRoutesFiltered(
      std::move(areaName), std::move(routeFilterType), std::move(filter));
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRoute>>>
OpenrCtrlHandler::semifuture_getAreaAdvertisedRoutesFiltered(
    std::unique_ptr<std::string> areaName,
    thrift::RouteFilterType routeFilterType,
    std::unique_ptr<thrift::AdvertisedRouteFilter> filter) {
  CHECK(prefixManager_);
  return prefixManager_->getAreaAdvertisedRoutes(
      std::move(*areaName), std::move(routeFilterType), std::move(*filter));
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRoute>>>
OpenrCtrlHandler::semifuture_getAdvertisedRoutesWithOriginationPolicy(
    thrift::RouteFilterType routeFilterType,
    std::unique_ptr<thrift::AdvertisedRouteFilter> filter) {
  CHECK(prefixManager_);
  return prefixManager_->getAdvertisedRoutesWithOriginationPolicy(
      std::move(routeFilterType), std::move(*filter));
}

/*
 *
 * Fib APIs
 *
 */

folly::SemiFuture<std::unique_ptr<thrift::RouteDatabase>>
OpenrCtrlHandler::semifuture_getRouteDb() {
  CHECK(fib_);
  return fib_->getRouteDb();
}

folly::SemiFuture<std::unique_ptr<thrift::RouteDatabaseDetail>>
OpenrCtrlHandler::semifuture_getRouteDetailDb() {
  CHECK(fib_);
  return fib_->getRouteDetailDb();
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::UnicastRoute>>>
OpenrCtrlHandler::semifuture_getUnicastRoutesFiltered(
    std::unique_ptr<std::vector<std::string>> prefixes) {
  CHECK(fib_);
  return fib_->getUnicastRoutes(std::move(*prefixes));
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::UnicastRoute>>>
OpenrCtrlHandler::semifuture_getUnicastRoutes() {
  folly::Promise<std::unique_ptr<std::vector<thrift::UnicastRoute>>> p;
  CHECK(fib_);
  return fib_->getUnicastRoutes({});
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::MplsRoute>>>
OpenrCtrlHandler::semifuture_getMplsRoutes() {
  CHECK(fib_);
  return fib_->getMplsRoutes({});
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::MplsRoute>>>
OpenrCtrlHandler::semifuture_getMplsRoutesFiltered(
    std::unique_ptr<std::vector<int32_t>> labels) {
  CHECK(fib_);
  return fib_->getMplsRoutes(std::move(*labels));
}

/*
 *
 * Spark APIs
 *
 */
folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_floodRestartingMsg() {
  CHECK(spark_);
  return spark_->floodRestartingMsg();
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::SparkNeighbor>>>
OpenrCtrlHandler::semifuture_getNeighbors() {
  CHECK(spark_);
  return spark_->getNeighbors();
}

/*
 *
 * Performance stats APIs
 *
 */
folly::SemiFuture<std::unique_ptr<thrift::PerfDatabase>>
OpenrCtrlHandler::semifuture_getPerfDb() {
  CHECK(fib_);
  return fib_->getPerfDb();
}

/*
 *
 * Decision APIs
 *
 */

folly::SemiFuture<std::unique_ptr<std::vector<thrift::ReceivedRouteDetail>>>
OpenrCtrlHandler::semifuture_getReceivedRoutes() {
  auto filter = std::make_unique<thrift::ReceivedRouteFilter>();
  return semifuture_getReceivedRoutesFiltered(std::move(filter));
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::ReceivedRouteDetail>>>
OpenrCtrlHandler::semifuture_getReceivedRoutesFiltered(
    std::unique_ptr<thrift::ReceivedRouteFilter> filter) {
  CHECK(decision_);
  return decision_->getReceivedRoutesFiltered(std::move(*filter));
}

folly::SemiFuture<std::unique_ptr<thrift::RouteDatabase>>
OpenrCtrlHandler::semifuture_getRouteDbComputed(
    std::unique_ptr<std::string> nodeName) {
  CHECK(decision_);
  return decision_->getDecisionRouteDb(*nodeName);
}

folly::coro::movable_task<
    std::unique_ptr<std::vector<thrift::UnicastRouteDetail>>>
OpenrCtrlHandler::co_getPrefixMgrPublishedStaticRoutes() {
  XCHECK(prefixManager_);
  co_return toUnicastRouteDetails(
      co_await prefixManager_->co_getPublishedStaticRoutes());
}

folly::coro::movable_task<
    std::unique_ptr<std::vector<thrift::UnicastRouteDetail>>>
OpenrCtrlHandler::co_getDecisionStaticRoutes() {
  XCHECK(decision_);
  co_return toUnicastRouteDetails(
      co_await decision_->co_getStaticUnicastRoutes());
}

folly::SemiFuture<std::unique_ptr<thrift::AdjDbs>>
OpenrCtrlHandler::semifuture_getDecisionAdjacencyDbs() {
  auto filter = std::make_unique<thrift::AdjacenciesFilter>();
  filter->selectAreas() = {*getSingleAreaOrThrow()};
  return semifuture_getDecisionAdjacenciesFiltered(std::move(filter))
      .deferValue([](std::unique_ptr<std::vector<thrift::AdjacencyDatabase>>&&
                         adjDbs) mutable {
        auto res = std::make_unique<thrift::AdjDbs>();
        for (auto& db : *adjDbs) {
          auto name = *db.thisNodeName();
          res->emplace(std::move(name), std::move(db));
        }
        return res;
      });
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdjacencyDatabase>>>
OpenrCtrlHandler::semifuture_getDecisionAdjacenciesFiltered(
    std::unique_ptr<thrift::AdjacenciesFilter> filter) {
  CHECK(decision_);
  return decision_->getDecisionAdjacenciesFiltered(std::move(*filter));
}

folly::SemiFuture<std::unique_ptr<
    std::map<std::string, std::vector<::openr::thrift::AdjacencyDatabase>>>>
OpenrCtrlHandler::semifuture_getDecisionAreaAdjacenciesFiltered(
    std::unique_ptr<thrift::AdjacenciesFilter> filter) {
  CHECK(decision_);
  return decision_->getDecisionAreaAdjacenciesFiltered(std::move(*filter));
}

folly::coro::movable_task<std::unique_ptr<
    std::map<std::string, std::vector<thrift::AdjacencyDatabase>>>>
OpenrCtrlHandler::co_getDecisionAreaAdjacenciesComputed(
    std::unique_ptr<thrift::AdjacenciesFilter> filter, bool bidir) {
  CHECK(decision_);
  co_return co_await decision_->co_getDecisionAreaAdjacenciesComputed(
      std::move(*filter), bidir);
}

/*
 *
 * Dispatcher APIs
 *
 */
folly::SemiFuture<std::unique_ptr<std::vector<std::vector<std::string>>>>
OpenrCtrlHandler::semifuture_getDispatcherFilters() {
  if (!dispatcher_) {
    folly::Promise<std::unique_ptr<std::vector<std::vector<std::string>>>> p;
    auto sf = p.getSemiFuture();
    p.setValue(nullptr);
    return sf;
  }
  return dispatcher_->getDispatcherFilters();
}

/*
 *
 * Profiler APIs
 *
 */
folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_startProfiler(bool enable) {
  OpenrProfiler::getInstance()->setEnabled(enable);
  return folly::makeSemiFuture(folly::Unit{});
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setProfilerFilter(
    std::unique_ptr<std::string> regex) {
  if (regex) {
    OpenrProfiler::getInstance()->setFilterRegex(*regex);
  }
  return folly::makeSemiFuture(folly::Unit{});
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::ProfilerStat>>>
OpenrCtrlHandler::semifuture_getProfilerStats() {
  auto stats = OpenrProfiler::getInstance()->getStats();
  auto result = std::make_unique<std::vector<thrift::ProfilerStat>>();
  result->reserve(stats.size());
  for (const auto& s : stats) {
    thrift::ProfilerStat thriftStat;
    thriftStat.name() = s.name;
    thriftStat.count() = s.count;
    thriftStat.p50_ms() = s.p50Ms;
    thriftStat.p90_ms() = s.p90Ms;
    thriftStat.p99_ms() = s.p99Ms;
    thriftStat.max_ms() = s.maxMs;
    thriftStat.total_ms() = s.totalMs;
    result->push_back(std::move(thriftStat));
  }
  return folly::makeSemiFuture(std::move(result));
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_clearProfilerStats() {
  OpenrProfiler::getInstance()->clearStats();
  return folly::makeSemiFuture(folly::Unit{});
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_resetRecvToAdvertiseMax() {
  resetRecvToAdvertiseMaxMs();
  return folly::makeSemiFuture(folly::Unit{});
}

/*
 *
 * KvStore APIs
 *
 */
folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreKeyVals(
    std::unique_ptr<std::vector<std::string>> filterKeys) {
  auto area = getSingleAreaOrThrow();
  co_return co_await co_getKvStoreKeyValsImpl(
      std::move(*filterKeys), std::move(*area), __FUNCTION__);
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreKeyValsArea(
    std::unique_ptr<std::vector<std::string>> filterKeys,
    std::unique_ptr<std::string> area) {
  co_return co_await co_getKvStoreKeyValsImpl(
      std::move(*filterKeys), std::move(*area), __FUNCTION__);
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreKeyValsImpl(
    std::vector<std::string> filterKeys,
    std::string area,
    std::string_view caller) {
  XLOGF(DBG5, "{} for keys: {}", caller, toString(filterKeys));

  thrift::KeyGetParams params;
  params.keys() = std::move(filterKeys);

  XCHECK(kvStore_) << "no kvstore initialized";
  co_return co_await kvStore_->co_getKvStoreKeyVals(
      std::move(area), std::move(params));
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreKeyValsFiltered(
    std::unique_ptr<thrift::KeyDumpParams> filter) {
  auto area = getSingleAreaOrThrow();
  co_return co_await co_getKvStoreKeyValsFilteredImpl(
      std::move(*filter), std::move(*area), __FUNCTION__);
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreKeyValsFilteredArea(
    std::unique_ptr<thrift::KeyDumpParams> filter,
    std::unique_ptr<std::string> area) {
  co_return co_await co_getKvStoreKeyValsFilteredImpl(
      std::move(*filter), std::move(*area), __FUNCTION__);
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreKeyValsFilteredImpl(
    thrift::KeyDumpParams filter, std::string area, std::string_view caller) {
  XLOGF(DBG5, "{} for keys: {}; area: {}", caller, toString(filter), area);

  if (!kvStore_) {
    throw thrift::KvStoreError(kKvStoreNotInitializedError);
  }

  std::set<std::string> areas;
  areas.insert(std::move(area));
  auto pubs = co_await kvStore_->co_dumpKvStoreKeys(
      std::move(filter), std::move(areas));
  if (pubs->empty()) {
    co_return std::make_unique<thrift::Publication>();
  }
  co_return std::make_unique<thrift::Publication>(std::move(*pubs->begin()));
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreHashFiltered(
    std::unique_ptr<thrift::KeyDumpParams> filter) {
  auto area = getSingleAreaOrThrow();
  co_return co_await co_getKvStoreHashFilteredImpl(
      std::move(*filter), std::move(*area), __FUNCTION__);
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreHashFilteredArea(
    std::unique_ptr<thrift::KeyDumpParams> filter,
    std::unique_ptr<std::string> area) {
  co_return co_await co_getKvStoreHashFilteredImpl(
      std::move(*filter), std::move(*area), __FUNCTION__);
}

folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
OpenrCtrlHandler::co_getKvStoreHashFilteredImpl(
    thrift::KeyDumpParams filter, std::string area, std::string_view caller) {
  XLOGF(DBG5, "{} for keys: {}; area: {}", caller, toString(filter), area);

  if (!kvStore_) {
    throw thrift::KvStoreError(kKvStoreNotInitializedError);
  }

  auto result = co_await kvStore_->co_dumpKvStoreHashes(
      std::move(area), std::move(filter));
  co_return result;
}

folly::coro::movable_task<std::unique_ptr<thrift::SetKeyValsResult>>
OpenrCtrlHandler::co_setKvStoreKeyValues(
    std::unique_ptr<thrift::KeySetParams> setParams,
    std::unique_ptr<std::string> area) {
  XLOGF(
      DBG5,
      "{} for keys: {}; area: {}",
      __FUNCTION__,
      toString(*setParams.get()),
      *area);

  XCHECK(kvStore_) << "no kvstore initialized";

  auto result = co_await kvStore_->co_setKvStoreKeyValues(
      std::move(*area), std::move(*setParams));
  co_return result;
}

folly::coro::movable_task<void>
OpenrCtrlHandler::co_setKvStoreKeyVals(
    std::unique_ptr<thrift::KeySetParams> setParams,
    std::unique_ptr<std::string> area) {
  XLOGF(
      DBG5,
      "{} for keys: {}; area: {}",
      __FUNCTION__,
      toString(*setParams.get()),
      *area);

  XCHECK(kvStore_) << "no kvstore initialized";

  co_await kvStore_->co_setKvStoreKeyVals(
      std::move(*area), std::move(*setParams));
}

folly::coro::movable_task<void>
OpenrCtrlHandler::co_persistSelfOriginatedKey(
    std::unique_ptr<thrift::KeySetParams> setParams,
    std::unique_ptr<std::string> area) {
  XLOGF(
      DBG5,
      "{} for keys: {}; area: {}",
      __FUNCTION__,
      toString(*setParams.get()),
      *area);

  XCHECK(kvStore_) << "no kvstore initialized";

  co_await kvStore_->co_persistSelfOriginatedKey(
      std::move(*area), std::move(*setParams));
}

folly::coro::movable_task<void>
OpenrCtrlHandler::co_unsetSelfOriginatedKey(
    std::unique_ptr<thrift::KeySetParams> setParams,
    std::unique_ptr<std::string> area) {
  XLOGF(
      DBG5,
      "{} for keys: {}; area: {}",
      __FUNCTION__,
      toString(*setParams.get()),
      *area);

  XCHECK(kvStore_) << "no kvstore initialized";

  co_await kvStore_->co_unsetSelfOriginatedKey(
      std::move(*area), std::move(*setParams));
}

folly::SemiFuture<bool>
OpenrCtrlHandler::semifuture_longPollKvStoreAdj(
    std::unique_ptr<thrift::KeyVals> snapshot) {
  return semifuture_longPollKvStoreAdjArea(
      getSingleAreaOrThrow(), std::move(snapshot));
}

folly::SemiFuture<bool>
OpenrCtrlHandler::semifuture_longPollKvStoreAdjArea(
    std::unique_ptr<std::string> area,
    std::unique_ptr<thrift::KeyVals> snapshot) {
  folly::Promise<bool> p;
  auto sf = p.getSemiFuture();

  auto timeStamp = getUnixTimeStampMs();
  auto requestId = pendingRequestId_++;

  thrift::KeyDumpParams params;

  /*
   * build thrift::KeyVals with "adj:" key ONLY
   * to ensure KvStore ONLY compare "adj:" key
   */
  thrift::KeyVals adjKeyVals;
  for (auto& [key, val] : *snapshot) {
    if (key.find(Constants::kAdjDbMarker.toString()) == 0) {
      adjKeyVals.emplace(key, val);
    }
  }

  // Only care about "adj:" key
  params.keys() = {Constants::kAdjDbMarker.toString()};
  // Only dump difference between KvStore and client snapshot
  params.keyValHashes() = std::move(adjKeyVals);

  // Explicitly do SYNC call to KvStore
  std::unique_ptr<thrift::Publication> thriftPub{nullptr};
  if (!kvStore_) {
    p.setException(thrift::OpenrError(kKvStoreNotInitializedError));
    return sf;
  }

  try {
    auto publications =
        kvStore_->semifuture_dumpKvStoreKeys(std::move(params), {*area}).get();
    XCHECK(publications);
    thriftPub = publications->empty() ? std::make_unique<thrift::Publication>()
                                      : std::make_unique<thrift::Publication>(
                                            std::move(*publications->begin()));
  } catch (std::exception const& ex) {
    p.setException(thrift::OpenrError(ex.what()));
    return sf;
  }

  if (thriftPub->keyVals()->size() > 0) {
    XLOG(DBG3, "AdjKey has been added/modified. Notify immediately");
    p.setValue(true);
  } else if (
      thriftPub->tobeUpdatedKeys().has_value() &&
      thriftPub->tobeUpdatedKeys().value().size() > 0) {
    XLOG(DBG3, "AdjKey has been deleted/expired. Notify immediately");
    p.setValue(true);
  } else {
    /*
     * Client provided data is consistent with KvStore.
     * Store req for future processing when there is publication
     * from KvStore.
     */
    XLOG(DBG3, "No adj change detected. Store req as pending request");
    longPollReqs_.withWLock([&](auto& longPollReq) {
      /*
       * Checked under the lock so a request cannot park after stop() has
       * completed the pending ones; nothing would complete it later.
       */
      if (stopping_) {
        p.setValue(false);
        return;
      }
      longPollReq[*area].emplace(
          requestId, std::make_pair(std::move(p), timeStamp));
    });
  }
  return sf;
}

folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
OpenrCtrlHandler::co_getKvStorePeers() {
  auto area = getSingleAreaOrThrow();
  co_return co_await co_getKvStorePeersImpl(std::move(*area));
}

folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
OpenrCtrlHandler::co_getKvStorePeersArea(std::unique_ptr<std::string> area) {
  co_return co_await co_getKvStorePeersImpl(std::move(*area));
}

folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
OpenrCtrlHandler::co_getKvStorePeersImpl(std::string area) {
  if (!kvStore_) {
    throw thrift::KvStoreError(kKvStoreNotInitializedError);
  }
  co_return co_await kvStore_->co_getKvStorePeers(std::move(area));
}

folly::coro::movable_task<
    std::unique_ptr<::std::vector<thrift::KvStoreAreaSummary>>>
OpenrCtrlHandler::co_getKvStoreAreaSummary(
    std::unique_ptr<std::set<std::string>> selectAreas) {
  XCHECK(kvStore_);
  auto result = co_await kvStore_->co_getKvStoreAreaSummaryInternal(
      std::move(*selectAreas));
  co_return result;
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::StreamSubscriberInfo>>>
OpenrCtrlHandler::semifuture_getSubscriberInfo(int64_t type) {
  folly::Promise<std::unique_ptr<std::vector<thrift::StreamSubscriberInfo>>>
      stream_sessions;
  auto sf = stream_sessions.getSemiFuture();

  ctrlEvb_->runInEventBaseThread([stream_sessions = std::move(stream_sessions),
                                  type = std::move(type),
                                  this]() mutable {
    std::vector<thrift::StreamSubscriberInfo> subscribers;
    if (type == 0) {
      /*
       * Queue streams: total_streamed_msgs counts the messages handed to
       * Thrift, last_msg_sent_time is the last hand-off (see
       * KvStoreStreamRegistry::getSubscriberInfo()).
       */
      if (isKvStoreStreamLimitsEnabled()) {
        subscribers = kvStoreStreams_->getSubscriberInfo();
      }
      kvStorePublishers_.withWLock([&](auto& kvStorePublishers_) {
        for (auto& [id, publisher] : kvStorePublishers_) {
          thrift::StreamSubscriberInfo subscriber;
          subscriber.subscriber_id() = id;

          auto currentTime = std::chrono::steady_clock::now();
          auto duration_time =
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  currentTime - publisher->subscription_time_);
          subscriber.uptime() = duration_time.count();
          subscriber.last_msg_sent_time() =
              std::chrono::time_point_cast<std::chrono::milliseconds>(
                  publisher->last_message_time_)
                  .time_since_epoch()
                  .count();
          subscriber.total_streamed_msgs() = publisher->total_messages_;

          subscribers.emplace_back(subscriber);
        }
      });
    } else if (type == 1) {
      if (isKvStoreStreamLimitsEnabled()) {
        subscribers = fibStreams_->getSubscriberInfo();
      } else {
        fibDetailSubscribers_.withWLock([&](auto& fibDetailSubscribers_) {
          for (auto& [id, publisher] : fibDetailSubscribers_) {
            thrift::StreamSubscriberInfo subscriber;
            subscriber.subscriber_id() = id;

            auto currentTime = std::chrono::steady_clock::now();
            auto duration_time =
                std::chrono::duration_cast<std::chrono::milliseconds>(
                    currentTime - publisher.upSince);
            subscriber.uptime() = duration_time.count();
            subscriber.last_msg_sent_time() =
                std::chrono::time_point_cast<std::chrono::milliseconds>(
                    publisher.last_message_time)
                    .time_since_epoch()
                    .count();
            subscriber.total_streamed_msgs() = publisher.total_messages;

            subscribers.emplace_back(subscriber);
          }
        });
      }
    } else {
      XLOG(INFO, "Invalid type input. Specify type as KVstore or FIB");
    }
    stream_sessions.setValue(
        std::make_unique<std::vector<thrift::StreamSubscriberInfo>>(
            std::move(subscribers)));
  });

  return sf;
}

apache::thrift::ServerStream<thrift::Publication>
OpenrCtrlHandler::subscribeKvStoreFilter(
    std::unique_ptr<thrift::KeyDumpParams> filter,
    std::unique_ptr<std::set<std::string>> selectAreas) {
  // Get new client-ID (monotonically increasing)
  auto clientToken = publisherToken_++;

  auto streamAndPublisher =
      apache::thrift::ServerStream<thrift::Publication>::createPublisher(
          [this, clientToken]() {
            kvStorePublishers_.withWLock([&](auto& kvStorePublishers_) {
              if (kvStorePublishers_.erase(clientToken)) {
                XLOGF(INFO, "KvStore snoop stream-{} ended.", clientToken);
              } else {
                XLOGF(
                    ERR,
                    "Can't remove unknown KvStore snoop stream-{}",
                    clientToken);
              }
              fb303::fbData->setCounter(
                  "subscribers.kvstore", kvStorePublishers_.size());
            });
          });

  kvStorePublishers_.withWLock([&](auto& kvStorePublishers_) {
    assert(kvStorePublishers_.count(clientToken) == 0);
    XLOGF(
        INFO,
        "KvStore snoop stream-{} started for areas: {}",
        clientToken,
        folly::join(", ", *selectAreas));
    auto kvStorePublisher = std::make_unique<KvStorePublisher>(
        *selectAreas,
        std::move(*filter),
        std::move(streamAndPublisher.second),
        std::chrono::steady_clock::now(),
        0);
    kvStorePublishers_.emplace(clientToken, std::move(kvStorePublisher));
    fb303::fbData->setCounter("subscribers.kvstore", kvStorePublishers_.size());
  });
  return std::move(streamAndPublisher.first);
}

folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
    thrift::Publication,
    thrift::Publication>>
OpenrCtrlHandler::co_subscribeAndGetKvStore() {
  // Before the first suspension, while the request context is this request's.
  auto client = describeRequestClient(getRequestContext());
  co_return co_await co_subscribeAndDumpKvStoreHelper(
      thrift::KeyDumpParams(), std::move(client));
}

folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
    thrift::Publication,
    thrift::Publication>>
OpenrCtrlHandler::co_subscribeAndGetKvStoreFiltered(
    std::unique_ptr<thrift::KeyDumpParams> filter) {
  // Before the first suspension, while the request context is this request's.
  auto client = describeRequestClient(getRequestContext());
  co_return co_await co_subscribeAndDumpKvStoreHelper(
      std::move(*filter), std::move(client));
}

folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
    std::vector<thrift::Publication>,
    thrift::Publication>>
OpenrCtrlHandler::co_subscribeAndGetAreaKvStores(
    std::unique_ptr<thrift::KeyDumpParams> filter,
    std::unique_ptr<std::set<std::string>> selectAreas) {
  // Before the first suspension, while the request context is this request's.
  auto client = describeRequestClient(getRequestContext());
  co_return co_await co_subscribeAndDumpKvStore(
      std::move(*filter), std::move(*selectAreas), std::move(client));
}

folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
    thrift::Publication,
    thrift::Publication>>
OpenrCtrlHandler::co_subscribeAndDumpKvStoreHelper(
    thrift::KeyDumpParams filter, std::string client) {
  std::set<std::string> selectAreas{*getSingleAreaOrThrow()};
  auto responseAndStream = co_await co_subscribeAndDumpKvStore(
      std::move(filter), std::move(selectAreas), std::move(client));
  auto pub = responseAndStream.response.empty()
      ? thrift::Publication{}
      : std::move(responseAndStream.response.front());
  co_return apache::thrift::
      ResponseAndServerStream<thrift::Publication, thrift::Publication>{
          std::move(pub), std::move(responseAndStream.stream)};
}

folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
    std::vector<thrift::Publication>,
    thrift::Publication>>
OpenrCtrlHandler::co_subscribeAndDumpKvStore(
    thrift::KeyDumpParams filter,
    std::set<std::string> selectAreas,
    std::string client) {
  if (!kvStore_) {
    throw thrift::KvStoreError(kKvStoreNotInitializedError);
  }

  /*
   * A queue stream keeps its handle here until the snapshot is ready, so a
   * queue that a limit closed during the dump ends the subscription before
   * the snapshot is sent.
   */
  std::optional<KvStoreStreamHandle> handle;
  std::optional<apache::thrift::ServerStream<thrift::Publication>> stream;
  if (isKvStoreStreamLimitsEnabled()) {
    handle.emplace(admitKvStoreStream(filter, selectAreas, std::move(client)));
  } else {
    stream.emplace(subscribeKvStoreFilter(
        std::make_unique<thrift::KeyDumpParams>(filter),
        std::make_unique<std::set<std::string>>(selectAreas)));
  }
  auto pubs = co_await kvStore_->co_dumpKvStoreKeys(
      std::move(filter), std::move(selectAreas));
  if (handle) {
    /*
     * A subscription that stop() overtook during its dump gets no stream:
     * Thrift would not pull it if its client grants no credit, and the open
     * stream would keep the server from stopping.
     */
    if (stopping_) {
      throw std::runtime_error(std::string(kKvStoreStreamStoppedError));
    }
    if (handle->queue().isClosed()) {
      facebook::fb303::fbData->addStatValue(
          "subscribers.kvstore.subscribe_rejects", 1, facebook::fb303::COUNT);
      facebook::fb303::fbData->addStatValue(
          "subscribers.kvstore.subscribe_rejects.queue_closed",
          1,
          facebook::fb303::COUNT);
      throw apache::thrift::TrustedServerException::appOverloadError(
          "KvStore stream closed at a memory limit while its snapshot was "
          "built");
    }
    stream.emplace(streamKvStore(std::move(*handle)));
  }
  for (auto& pub : *pubs) {
    pub.timestamp_ms() = getUnixTimeStampMs();
  }
  co_return apache::thrift::ResponseAndServerStream<
      std::vector<thrift::Publication>,
      thrift::Publication>{std::move(*pubs), std::move(*stream)};
}

bool
OpenrCtrlHandler::isKvStoreStreamLimitsEnabled() const {
  return config_ && config_->isCtrlThriftServerLimitsEnabled();
}

KvStoreStreamHandle
OpenrCtrlHandler::admitKvStoreStream(
    const thrift::KeyDumpParams& filter,
    const std::set<std::string>& selectAreas,
    std::string client) {
  const auto clientToken = publisherToken_++;
  const auto limits = kvStoreStreamLimits_.copy();
  auto handle = kvStoreStreams_->tryAdd(
      clientToken,
      KvStorePublicationFilter(selectAreas, filter),
      limits,
      std::move(client));
  if (!handle) {
    const auto& rejection = handle.error();
    if (rejection.reason == KvStoreStreamRejection::Reason::STOPPED) {
      throw std::runtime_error(std::string(kKvStoreStreamStoppedError));
    }
    const bool snapshots =
        rejection.reason == KvStoreStreamRejection::Reason::SNAPSHOTS_IN_FLIGHT;
    facebook::fb303::fbData->addStatValue(
        "subscribers.kvstore.subscribe_rejects", 1, facebook::fb303::COUNT);
    facebook::fb303::fbData->addStatValue(
        snapshots ? "subscribers.kvstore.subscribe_rejects.snapshots"
                  : "subscribers.kvstore.subscribe_rejects.subscribers",
        1,
        facebook::fb303::COUNT);
    auto message = fmt::format(
        "KvStore stream admission limit reached: {} ({} of {} snapshots in "
        "flight, {} of {} subscribers)",
        snapshots ? "snapshots in flight" : "subscribers",
        rejection.snapshotsInFlight,
        limits.maxSnapshotsInFlight,
        rejection.subscribers,
        limits.maxSubscribers);
    XLOGF_EVERY_MS(
        WARNING,
        kKvStoreStreamRejectLogIntervalMs,
        "KvStore stream-{} rejected: {}",
        clientToken,
        message);
    /*
     * The app-overload error keeps its type on the wire: the client receives
     * a TApplicationException of type LOADSHEDDING.
     */
    throw apache::thrift::TrustedServerException::appOverloadError(message);
  }
  XLOGF(
      INFO,
      "KvStore stream-{} admitted for areas: {}",
      clientToken,
      folly::join(", ", selectAreas));
  return std::move(*handle);
}

std::string
OpenrCtrlHandler::describeRequestClient(
    const apache::thrift::Cpp2RequestContext* requestContext) {
  const auto* connContext =
      requestContext ? requestContext->getConnectionContext() : nullptr;
  if (!connContext) {
    return "unknown client";
  }
  const auto* peerAddress = connContext->getPeerAddress();
  auto peerCommonName = connContext->getPeerCommonName();
  if (peerCommonName.empty()) {
    peerCommonName = "no peer CN";
  }
  return fmt::format(
      "{} ({})",
      peerAddress && peerAddress->isInitialized() ? peerAddress->describe()
                                                  : "unknown address",
      peerCommonName);
}

void
OpenrCtrlHandler::onKvStoreStreamStatsTimeout() {
  kvStoreStreams_->evaluateSlowClients(
      kvStoreStreamLimits_.copy(), std::chrono::steady_clock::now());
  fibStreams_->closeExpiredConnections(
      std::chrono::steady_clock::now(), Constants::kFibStreamCloseGracePeriod);
  if (!stopping_) {
    kvStoreStreamStatsTimer_->scheduleTimeout(
        Constants::kKvStoreStreamStatsInterval);
  }
}

void
OpenrCtrlHandler::closeExpiredFibConnectionsForTest(
    std::chrono::steady_clock::time_point now) {
  fibStreams_->closeExpiredConnections(
      now, Constants::kFibStreamCloseGracePeriod);
}

FibStreamQueue::CloseConnection
OpenrCtrlHandler::getFibConnectionCloser() {
  const auto* request = getRequestContext();
  const auto* connection = request ? request->getConnectionContext() : nullptr;
  if (!connection || !connection->getTransport() ||
      !connection->getWorkerContext()) {
    return {};
  }
  const auto* transport = connection->getTransport();
  auto* evb = connection->getWorkerContext()->getWorkerEventBase();
  const auto closed = connection->getCancellationToken();
  return [transport, evb, closed](std::weak_ptr<FibStreamQueue> queue) {
    if (closed.isCancellationRequested()) {
      return;
    }
    evb->runInEventBaseThread([transport, closed, queue = std::move(queue)]() {
      /*
       * Connection cancellation and transport destruction run on this IO
       * thread. Check the token before dereferencing the borrowed transport.
       * A destroyed stream needs no connection teardown.
       */
      if (auto owner = queue.lock();
          owner && owner->isClosed() && !closed.isCancellationRequested()) {
        const_cast<folly::AsyncTransport*>(transport)->closeNow();
      }
    });
  };
}

std::shared_ptr<FibStreamQueue>
OpenrCtrlHandler::admitFibStream(FibStreamType type) {
  const auto clientToken = publisherToken_++;
  try {
    XLOGF(
        INFO,
        "Fib {} stream-{} started.",
        type == FibStreamType::NORMAL ? "snoop" : "detail snoop",
        clientToken);
    return fibStreams_->add(
        clientToken, type, fibStreamLimits_, getFibConnectionCloser());
  } catch (const apache::thrift::TrustedServerException& error) {
    fb303::fbData->addStatValue(
        "subscribers.fib.subscribe_rejects", 1, fb303::COUNT);
    XLOGF_EVERY_MS(
        WARNING,
        kFibStreamRejectLogIntervalMs,
        "FIB {} stream-{} rejected for {}: {} (limit {})",
        type == FibStreamType::NORMAL ? "normal" : "detail",
        clientToken,
        describeRequestClient(getRequestContext()),
        error.what(),
        fibStreamLimits_.maxSubscribers);
    throw;
  }
}

void
OpenrCtrlHandler::runKvStoreStreamStatsTimeoutForTest() {
  XCHECK(kvStoreStreamStatsTimer_);
  ctrlEvb_->getEvb()->runInEventBaseThreadAndWait([this]() {
    // A timeout that fired is no longer scheduled.
    kvStoreStreamStatsTimer_->cancelTimeout();
    onKvStoreStreamStatsTimeout();
  });
}

bool
OpenrCtrlHandler::isKvStoreStreamStatsTimerScheduledForTest() {
  bool scheduled{false};
  ctrlEvb_->getEvb()->runImmediatelyOrRunInEventBaseThreadAndWait([&]() {
    scheduled =
        kvStoreStreamStatsTimer_ && kvStoreStreamStatsTimer_->isScheduled();
  });
  return scheduled;
}

folly::coro::AsyncGenerator<thrift::Publication&&>
OpenrCtrlHandler::streamKvStore(KvStoreStreamHandle handle) {
  /*
   * First pull: Thrift starts the stream once the snapshot (the first
   * response) is queued for write and the client has credit.
   */
  handle.releaseSnapshotSlot();
  while (true) {
    co_yield co_await handle.queue().pop();
  }
}

apache::thrift::ServerStream<thrift::RouteDatabaseDelta>
OpenrCtrlHandler::subscribeFib() {
  if (isKvStoreStreamLimitsEnabled()) {
    auto reader = fibUpdatesReader_.rlock();
    if (stopping_ || !reader->has_value() || reader->value().getError()) {
      throw std::runtime_error(
          "FIB update stream unavailable; retry with a new snapshot");
    }
    return apache::thrift::ServerStream<thrift::RouteDatabaseDelta>(
        streamFib<thrift::RouteDatabaseDelta>(
            admitFibStream(FibStreamType::NORMAL)));
  }
  // Get new client-ID (monotonically increasing)
  auto clientToken = publisherToken_++;

  auto streamAndPublisher =
      apache::thrift::ServerStream<thrift::RouteDatabaseDelta>::createPublisher(
          [this, clientToken]() {
            fibPublishers_.withWLock([&clientToken](auto& fibPublishers) {
              if (fibPublishers.erase(clientToken)) {
                XLOGF(INFO, "Fib snoop stream-{} ended.", clientToken);
              } else {
                XLOGF(
                    ERR,
                    "Can't remove unknown Fib snoop stream-{}",
                    clientToken);
              }
              fb303::fbData->setCounter(
                  "subscribers.fib", fibPublishers.size());
            });
          });

  fibPublishers_.withWLock([&clientToken,
                            &streamAndPublisher](auto& fibPublishers) {
    assert(fibPublishers.count(clientToken) == 0);
    XLOGF(INFO, "Fib snoop stream-{} started.", clientToken);
    fibPublishers.emplace(clientToken, std::move(streamAndPublisher.second));
    fb303::fbData->setCounter("subscribers.fib", fibPublishers.size());
  });

  return std::move(streamAndPublisher.first);
}

folly::SemiFuture<apache::thrift::ResponseAndServerStream<
    thrift::RouteDatabase,
    thrift::RouteDatabaseDelta>>
OpenrCtrlHandler::semifuture_subscribeAndGetFib() {
  auto stream = subscribeFib();
  return semifuture_getRouteDb().defer(
      [stream = std::move(stream)](
          folly::Try<std::unique_ptr<thrift::RouteDatabase>>&& db) mutable {
        db.throwUnlessValue();
        return apache::thrift::ResponseAndServerStream<
            thrift::RouteDatabase,
            thrift::RouteDatabaseDelta>{
            std::move(*db.value()), std::move(stream)};
      });
}

apache::thrift::ServerStream<thrift::RouteDatabaseDeltaDetail>
OpenrCtrlHandler::subscribeFibDetail() {
  if (isKvStoreStreamLimitsEnabled()) {
    auto reader = fibUpdatesReader_.rlock();
    if (stopping_ || !reader->has_value() || reader->value().getError()) {
      throw std::runtime_error(
          "FIB update stream unavailable; retry with a new snapshot");
    }
    return apache::thrift::ServerStream<thrift::RouteDatabaseDeltaDetail>(
        streamFib<thrift::RouteDatabaseDeltaDetail>(
            admitFibStream(FibStreamType::DETAIL)));
  }
  // Get new client-ID (monotonically increasing)
  auto clientToken = publisherToken_++;

  auto streamAndPublisher = apache::thrift::ServerStream<
      thrift::RouteDatabaseDeltaDetail>::createPublisher([this, clientToken]() {
    fibDetailSubscribers_.withWLock([&clientToken](auto& fibDetailSubscribers) {
      if (fibDetailSubscribers.erase(clientToken)) {
        XLOGF(INFO, "Fib detail snoop stream-{} ended.", clientToken);
      } else {
        XLOGF(
            ERR,
            "Can't remove unknown Fib detail snoop stream-{}",
            clientToken);
      }
      fb303::fbData->setCounter(
          "subscribers.fibDetail", fibDetailSubscribers.size());
    });
  });

  fibDetailSubscribers_.withWLock(
      [&clientToken, &streamAndPublisher](auto& fibDetailSubscribers) {
        assert(fibDetailSubscribers.count(clientToken) == 0);
        XLOGF(INFO, "Fib detail snoop stream-{} started.", clientToken);
        auto publisher = std::make_unique<apache::thrift::ServerStreamPublisher<
            thrift::RouteDatabaseDeltaDetail>>(
            std::move(streamAndPublisher.second));
        FibStreamSubscriber fib_subscriber(
            std::chrono::steady_clock::now(), std::move(publisher));
        fibDetailSubscribers.emplace(clientToken, std::move(fib_subscriber));
        fb303::fbData->setCounter(
            "subscribers.fibDetail", fibDetailSubscribers.size());
      });

  return std::move(streamAndPublisher.first);
}

folly::SemiFuture<apache::thrift::ResponseAndServerStream<
    thrift::RouteDatabaseDetail,
    thrift::RouteDatabaseDeltaDetail>>
OpenrCtrlHandler::semifuture_subscribeAndGetFibDetail() {
  auto stream = subscribeFibDetail();
  return semifuture_getRouteDetailDb().defer(
      [stream = std::move(stream)](
          folly::Try<std::unique_ptr<thrift::RouteDatabaseDetail>>&&
              db) mutable {
        db.throwUnlessValue();
        return apache::thrift::ResponseAndServerStream<
            thrift::RouteDatabaseDetail,
            thrift::RouteDatabaseDeltaDetail>{
            std::move(*db.value()), std::move(stream)};
      });
}

/*
 *
 * LinkMonitor APIs
 *
 */
folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setNodeOverload() {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setNodeOverload(true);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetNodeOverload() {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setNodeOverload(false);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setInterfaceOverload(
    std::unique_ptr<std::string> interfaceName) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setInterfaceOverload(
      std::move(*interfaceName), true);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetInterfaceOverload(
    std::unique_ptr<std::string> interfaceName) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setInterfaceOverload(
      std::move(*interfaceName), false);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setInterfaceMetric(
    std::unique_ptr<std::string> interfaceName, int32_t overrideMetric) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setLinkMetric(
      std::move(*interfaceName), overrideMetric);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetInterfaceMetric(
    std::unique_ptr<std::string> interfaceName) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setLinkMetric(
      std::move(*interfaceName), std::nullopt);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setAdjacencyMetric(
    std::unique_ptr<std::string> interfaceName,
    std::unique_ptr<std::string> adjNodeName,
    int32_t overrideMetric) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setAdjacencyMetric(
      std::move(*interfaceName), std::move(*adjNodeName), overrideMetric);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetAdjacencyMetric(
    std::unique_ptr<std::string> interfaceName,
    std::unique_ptr<std::string> adjNodeName) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setAdjacencyMetric(
      std::move(*interfaceName), std::move(*adjNodeName), std::nullopt);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setNodeInterfaceMetricIncrement(
    int32_t metricIncrementVal) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setNodeInterfaceMetricIncrement(
      metricIncrementVal);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetNodeInterfaceMetricIncrement() {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_unsetNodeInterfaceMetricIncrement();
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setInterfaceMetricIncrement(
    std::unique_ptr<std::string> interfaceName, int32_t metricIncrementVal) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setInterfaceMetricIncrement(
      std::move(*interfaceName), metricIncrementVal);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetInterfaceMetricIncrement(
    std::unique_ptr<std::string> interfaceName) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_unsetInterfaceMetricIncrement(
      std::move(*interfaceName));
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setInterfaceMetricIncrementMulti(
    std::unique_ptr<std::vector<std::string>> interfaces,
    int32_t metricIncrementVal) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_setInterfaceMetricIncrementMulti(
      std::move(*interfaces), metricIncrementVal);
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_unsetInterfaceMetricIncrementMulti(
    std::unique_ptr<std::vector<std::string>> interfaces) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_unsetInterfaceMetricIncrementMulti(
      std::move(*interfaces));
}

folly::SemiFuture<std::unique_ptr<thrift::DumpLinksReply>>
OpenrCtrlHandler::semifuture_getInterfaces() {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_getInterfaces();
}

folly::SemiFuture<std::unique_ptr<thrift::AdjacencyDatabase>>
OpenrCtrlHandler::semifuture_getLinkMonitorAdjacencies() {
  CHECK(linkMonitor_);
  auto filter = std::make_unique<thrift::AdjacenciesFilter>();
  filter->selectAreas() = {*getSingleAreaOrThrow()};
  return semifuture_getLinkMonitorAdjacenciesFiltered(std::move(filter))
      .deferValue([](std::unique_ptr<std::vector<thrift::AdjacencyDatabase>>&&
                         dbs) mutable {
        thrift::AdjacencyDatabase db;
        if (!dbs->empty()) {
          db = std::move(*dbs->begin());
        }
        return std::make_unique<thrift::AdjacencyDatabase>(std::move(db));
      });
}

folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdjacencyDatabase>>>
OpenrCtrlHandler::semifuture_getLinkMonitorAdjacenciesFiltered(
    std::unique_ptr<thrift::AdjacenciesFilter> filter) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_getAdjacencies(std::move(*filter));
}

folly::SemiFuture<std::unique_ptr<
    std::map<std::string, std::vector<thrift::AdjacencyDatabase>>>>
OpenrCtrlHandler::semifuture_getLinkMonitorAreaAdjacenciesFiltered(
    std::unique_ptr<thrift::AdjacenciesFilter> filter) {
  CHECK(linkMonitor_);
  return linkMonitor_->semifuture_getAreaAdjacencies(std::move(*filter));
}

/*
 *
 * ConfigStore API
 *
 */
folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setConfigKey(
    std::unique_ptr<std::string> key, std::unique_ptr<std::string> value) {
  CHECK(configStore_);
  return configStore_->store(std::move(*key), std::move(*value));
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_eraseConfigKey(std::unique_ptr<std::string> key) {
  CHECK(configStore_);
  auto sf = configStore_->erase(std::move(*key));
  return std::move(sf).defer([](folly::Try<bool>&&) { return folly::Unit(); });
}

folly::SemiFuture<std::unique_ptr<std::string>>
OpenrCtrlHandler::semifuture_getConfigKey(std::unique_ptr<std::string> key) {
  CHECK(configStore_);
  auto sf = configStore_->load(std::move(*key));
  return std::move(sf).defer(
      [](folly::Try<std::optional<std::string>>&& val) mutable {
        if (val.hasException() || !val->has_value()) {
          throw thrift::OpenrError("key doesn't exists");
        }
        return std::make_unique<std::string>(std::move(val).value().value());
      });
}

/*
 *
 * RibPolicy APIs
 *
 */

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_setRibPolicy(
    std::unique_ptr<thrift::RibPolicy> policy) {
  return decision_->setRibPolicy(*policy);
}

folly::SemiFuture<std::unique_ptr<thrift::RibPolicy>>
OpenrCtrlHandler::semifuture_getRibPolicy() {
  return decision_->getRibPolicy().deferValue([](thrift::RibPolicy&& policy) {
    return std::make_unique<thrift::RibPolicy>(policy);
  });
}

folly::SemiFuture<folly::Unit>
OpenrCtrlHandler::semifuture_clearRibPolicy() {
  return decision_->clearRibPolicy();
}

} // namespace openr
