/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <string_view>

#include <fb303/BaseService.h>
#include <folly/Synchronized.h>
#include <folly/container/F14Map.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/io/async/AsyncTimeout.h>
#include <openr/common/Types.h>
#include <openr/config-store/PersistentStore.h>
#include <openr/config/Config.h>
#include <openr/ctrl-server/FibStreamRegistry.h>
#include <openr/ctrl-server/KvStoreStreamRegistry.h>
#include <openr/decision/Decision.h>
#include <openr/dispatcher/Dispatcher.h>
#include <openr/fib/Fib.h>
#include <openr/if/gen-cpp2/OpenrCtrl.h>
#include <openr/if/gen-cpp2/OpenrCtrlCpp.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/kvstore/KvStore.h>
#include <openr/kvstore/KvStorePublisher.h>
#include <openr/link-monitor/LinkMonitor.h>
#include <openr/monitor/Monitor.h>
#include <openr/prefix-manager/PrefixManager.h>
#include <openr/spark/Spark.h>

namespace openr {

struct FibStreamSubscriber {
  FibStreamSubscriber(
      std::chrono::steady_clock::time_point upSince,
      std::unique_ptr<apache::thrift::ServerStreamPublisher<
          thrift::RouteDatabaseDeltaDetail>> publisher)
      : upSince(upSince), publisher(std::move(publisher)), total_messages(0) {}

  std::chrono::steady_clock::time_point upSince;
  std::unique_ptr<
      apache::thrift::ServerStreamPublisher<thrift::RouteDatabaseDeltaDetail>>
      publisher;
  int64_t total_messages;
  std::chrono::system_clock::time_point last_message_time;
};

class OpenrCtrlHandler final : public thrift::OpenrCtrlCppSvIf,
                               public facebook::fb303::BaseService {
 public:
  /**
   * NOTE: If acceptablePeerCommonNames is empty then check for peerName is
   *       skipped
   */
  OpenrCtrlHandler(
      const std::string& nodeName,
      const folly::F14FastSet<std::string>& acceptablePeerCommonNames,
      OpenrEventBase* ctrlEvb,
      Decision* decision,
      Fib* fib,
      KvStore<thrift::OpenrCtrlCppAsyncClient>* kvStore,
      LinkMonitor* linkMonitor,
      Monitor* Monitor,
      PersistentStore* configStore,
      PrefixManager* prefixManager,
      Spark* spark,
      std::shared_ptr<const Config> config,
      Dispatcher* dispatcher = nullptr);

  ~OpenrCtrlHandler() override;

  /*
   * Complete every request that only this handler can finish: parked
   * long-polls and KvStore/Fib streams. Long-polls arriving afterwards
   * return immediately instead of parking.
   *
   * Must be called before stopping the Thrift servers serving this handler.
   * Once the inter-module queues are closed nothing else completes a parked
   * long-poll, so the server cannot drain it within its workers join timeout
   * and aborts. Safe to call more than once; the destructor calls it too.
   */
  void stop();

  /*
   * After stop(), waits up to `timeout` for the KvStore queue streams to end.
   * False when a stream is still open: Thrift does not pull a stream it paused
   * (send quota, no client credit) again, so only closing its connection ends
   * it (endCtrlStreams() in MainUtil).
   */
  bool waitForKvStoreStreamsToEnd(std::chrono::milliseconds timeout);
  bool waitForFibStreamsToEnd(std::chrono::milliseconds timeout);

  /*
   *
   * fb303 service APIs
   *
   */

  facebook::fb303::cpp2::fb303_status getStatus() override;

  void getCounters(std::map<std::string, int64_t>& _return) override;
  void getRegexCounters(
      std::map<std::string, int64_t>& _return,
      std::unique_ptr<std::string> regex) override;
  void getSelectedCounters(
      std::map<std::string, int64_t>& _return,
      std::unique_ptr<std::vector<std::string>> keys) override;
  int64_t getCounter(std::unique_ptr<std::string> key) override;

  // Openr Node Name
  folly::coro::movable_task<std::unique_ptr<std::string>> co_getMyNodeName()
      override;

  /*
   *
   * config APIs
   *
   */

  void getRunningConfig(std::string& _return) override;

  void getRunningConfigThrift(thrift::OpenrConfig& _config) override;

  void dryrunConfig(
      ::std::string& _return, std::unique_ptr<::std::string> file) override;

  folly::SemiFuture<std::unique_ptr<thrift::OpenrDrainState>>
  semifuture_getDrainState(std::unique_ptr<std::string> nodeName) override;

  /*
   *
   * OpenR initialization APIs
   *
   */

  void getInitializationEvents(
      std::map<thrift::InitializationEvent, int64_t>& _return) override;

  bool initializationConverged() override;

  int64_t getInitializationDurationMs() override;

  /*
   *
   * Monitor APIs
   *
   */

  void getEventLogs(std::vector<::std::string>& _return) override;

  /*
   *
   * PrefixManager APIs
   *
   */

  folly::SemiFuture<folly::Unit> semifuture_advertisePrefixes(
      std::unique_ptr<std::vector<thrift::PrefixEntry>> prefixes) override;

  folly::SemiFuture<folly::Unit> semifuture_withdrawPrefixes(
      std::unique_ptr<std::vector<thrift::PrefixEntry>> prefixes) override;

  folly::SemiFuture<folly::Unit> semifuture_withdrawPrefixesByType(
      thrift::PrefixType prefixType) override;

  folly::SemiFuture<folly::Unit> semifuture_syncPrefixesByType(
      thrift::PrefixType prefixType,
      std::unique_ptr<std::vector<thrift::PrefixEntry>> prefixes) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::PrefixEntry>>>
  semifuture_getPrefixes() override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::PrefixEntry>>>
  semifuture_getPrefixesByType(thrift::PrefixType prefixType) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRouteDetail>>>
  semifuture_getAdvertisedRoutes() override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRouteDetail>>>
  semifuture_getAdvertisedRoutesFiltered(
      std::unique_ptr<thrift::AdvertisedRouteFilter> filter) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRoute>>>
  semifuture_getAreaAdvertisedRoutes(
      std::unique_ptr<std::string> areaName,
      thrift::RouteFilterType routeFilterType) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRoute>>>
  semifuture_getAreaAdvertisedRoutesFiltered(
      std::unique_ptr<std::string> areaName,
      thrift::RouteFilterType routeFilterType,
      std::unique_ptr<thrift::AdvertisedRouteFilter> filter) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdvertisedRoute>>>
  semifuture_getAdvertisedRoutesWithOriginationPolicy(
      thrift::RouteFilterType routeFilterType,
      std::unique_ptr<thrift::AdvertisedRouteFilter> filter) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::OriginatedPrefixEntry>>>
  semifuture_getOriginatedPrefixes() override;

  /*
   *
   * Fib APIs
   *
   */

  folly::SemiFuture<std::unique_ptr<thrift::RouteDatabase>>
  semifuture_getRouteDb() override;

  folly::SemiFuture<std::unique_ptr<thrift::RouteDatabaseDetail>>
  semifuture_getRouteDetailDb() override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::UnicastRoute>>>
  semifuture_getUnicastRoutesFiltered(
      std::unique_ptr<std::vector<::std::string>> prefixes) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::UnicastRoute>>>
  semifuture_getUnicastRoutes() override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::MplsRoute>>>
  semifuture_getMplsRoutesFiltered(
      std::unique_ptr<std::vector<int32_t>> labels) override;

  folly::SemiFuture<std::unique_ptr<std::vector<openr::thrift::MplsRoute>>>
  semifuture_getMplsRoutes() override;

  /*
   *
   * Spark APIs
   *
   */

  folly::SemiFuture<folly::Unit> semifuture_floodRestartingMsg() override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::SparkNeighbor>>>
  semifuture_getNeighbors() override;

  /*
   *
   * Performance stats APIs
   *
   */

  folly::SemiFuture<std::unique_ptr<thrift::PerfDatabase>>
  semifuture_getPerfDb() override;

  /*
   *
   * Decision APIs
   *
   */

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::ReceivedRouteDetail>>>
  semifuture_getReceivedRoutes() override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::ReceivedRouteDetail>>>
  semifuture_getReceivedRoutesFiltered(
      std::unique_ptr<thrift::ReceivedRouteFilter> filter) override;

  folly::SemiFuture<std::unique_ptr<thrift::AdjDbs>>
  semifuture_getDecisionAdjacencyDbs() override;

  /*
   * DEPRECATED. Perfer getDecisionAreaAdjacenciesFiltered to return the areas
   * as well.
   */
  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdjacencyDatabase>>>
  semifuture_getDecisionAdjacenciesFiltered(
      std::unique_ptr<thrift::AdjacenciesFilter> filter) override;

  folly::SemiFuture<std::unique_ptr<
      std::map<std::string, std::vector<thrift::AdjacencyDatabase>>>>
  semifuture_getDecisionAreaAdjacenciesFiltered(
      std::unique_ptr<thrift::AdjacenciesFilter> filter) override;

  folly::coro::movable_task<std::unique_ptr<
      std::map<std::string, std::vector<thrift::AdjacencyDatabase>>>>
  co_getDecisionAreaAdjacenciesComputed(
      std::unique_ptr<thrift::AdjacenciesFilter> filter, bool bidir) override;

  folly::SemiFuture<std::unique_ptr<thrift::RouteDatabase>>
  semifuture_getRouteDbComputed(std::unique_ptr<std::string> nodeName) override;

  folly::coro::movable_task<
      std::unique_ptr<std::vector<thrift::UnicastRouteDetail>>>
  co_getPrefixMgrPublishedStaticRoutes() override;

  folly::coro::movable_task<
      std::unique_ptr<std::vector<thrift::UnicastRouteDetail>>>
  co_getDecisionStaticRoutes() override;

  /*
   *
   * Dispatcher APIs
   *
   */

  folly::SemiFuture<std::unique_ptr<std::vector<std::vector<std::string>>>>
  semifuture_getDispatcherFilters() override;

  /*
   *
   * Profiler APIs
   *
   */

  folly::SemiFuture<folly::Unit> semifuture_startProfiler(bool enable) override;

  folly::SemiFuture<folly::Unit> semifuture_setProfilerFilter(
      std::unique_ptr<std::string> regex) override;

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::ProfilerStat>>>
  semifuture_getProfilerStats() override;

  folly::SemiFuture<folly::Unit> semifuture_clearProfilerStats() override;

  folly::SemiFuture<folly::Unit> semifuture_resetRecvToAdvertiseMax() override;

  // Subscriber Info API

  folly::SemiFuture<std::unique_ptr<std::vector<thrift::StreamSubscriberInfo>>>
  semifuture_getSubscriberInfo(int64_t type) override;

  /**
   * KvStore APIs
   */

  /**
   * API to return key-val pairs by given:
   *  - a set of string "keys"; (ATTN: this is NOT regex matching)
   *  - a specific area;
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsArea(
      std::unique_ptr<std::vector<std::string>> filterKeys,
      std::unique_ptr<std::string> area) override;

  /**
   * [Backward Compatibility] Same as above, but use local KvStoreDb's area
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyVals(
      std::unique_ptr<std::vector<std::string>> filterKeys) override;

  /**
   * API to return key-val pairs by given:
   *  - thrift::KeyDumpParams;
   *  - a specific area;
   *
   * ATTN: thrift::KeyDumpParams is an advanced version of matching with:
   *  - keyPrefixList; (ATTN: this is regex matching)
   *  - originatorIds; (ATTN: this is NOT regex matching)
   *  - operator to support AND/OR condition matching;
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override;

  /**
   * [Backward Compatibility] Same as above, but use local KvStoreDb's area
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFiltered(
      std::unique_ptr<thrift::KeyDumpParams> filter) override;

  /**
   * API to return key-val HASHes(NO binary value included) only by given:
   *  - thrift::KeyDumpParams;
   *  - a specific area;
   *
   * ATTN: same as above usage of thrift::KeyDumpParams
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreHashFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override;

  /**
   * [Backward Compatibility] Same as above, but use local KvStoreDb's area
   */
  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreHashFiltered(
      std::unique_ptr<thrift::KeyDumpParams> filter) override;

  /**
   * API to set key-val pairs by given:
   *  - thrift::KeySetParams;
   *  - a specifc area;
   *
   * ATTN: set key will automatically trigger (K, V) merge operation to:
   *  1. update local kvStoreDb;
   *  2. flood the delta update to peers if any;
   * new api with debug info
   */
  folly::coro::movable_task<std::unique_ptr<thrift::SetKeyValsResult>>
  co_setKvStoreKeyValues(
      std::unique_ptr<thrift::KeySetParams> setParams,
      std::unique_ptr<std::string> area) override;

  /**
   * API to set key-val pairs by given:
   *  - thrift::KeySetParams;
   *  - a specifc area;
   *
   * ATTN: set key will automatically trigger (K, V) merge operation to:
   *  1. update local kvStoreDb;
   *  2. flood the delta update to peers if any;
   */
  folly::coro::movable_task<void> co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> setParams,
      std::unique_ptr<std::string> area) override;

  /**
   * Authoritative API to set key-val pairs by given:
   *  - thrift::KeySetParams;
   *  - a specifc area;
   */
  folly::coro::movable_task<void> co_persistSelfOriginatedKey(
      std::unique_ptr<thrift::KeySetParams> setParams,
      std::unique_ptr<std::string> area) override;

  /**
   * API to unset self-originated key-val pairs by given:
   *  - thrift::KeySetParams;
   *  - a specifc area;
   */
  folly::coro::movable_task<void> co_unsetSelfOriginatedKey(
      std::unique_ptr<thrift::KeySetParams> setParams,
      std::unique_ptr<std::string> area) override;

  /**
   * API to dump existing peers in a specified area.
   */
  folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
  co_getKvStorePeersArea(std::unique_ptr<std::string> area) override;

  /**
   * [Backward Compatibility] Same as above, but use local KvStoreDb's area
   */
  folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
  co_getKvStorePeers() override;

  /**
   * API to return structured thrift::KvStoreAreaSummary to include:
   *  - selected area names;
   *  - number of key-val pairs;
   *  - total of key-val bytes;
   *  - peers in each area;
   *  - counters in each area;
   *  - etc;
   */
  folly::coro::movable_task<
      std::unique_ptr<::std::vector<thrift::KvStoreAreaSummary>>>
  co_getKvStoreAreaSummary(
      std::unique_ptr<std::set<std::string>> selectAreas) override;

  /*
   * Stream API's
   * Intentionally not use SemiFuture as stream is async by nature and we will
   * immediately create and return the stream handler
   */
  apache::thrift::ServerStream<thrift::Publication> subscribeKvStoreFilter(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::set<std::string>> selectAreas);

  apache::thrift::ServerStream<thrift::RouteDatabaseDelta> subscribeFib();

  apache::thrift::ServerStream<thrift::RouteDatabaseDeltaDetail>
  subscribeFibDetail();

  /*
   * Registers the subscriber, then dumps the KvStore. A key update that
   * KvStore publishes after the dump arrives on the stream. `client` names
   * the subscriber in stream logs (describeRequestClient()); the Thrift
   * entry points pass their request's.
   */
  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      std::vector<thrift::Publication>,
      thrift::Publication>>
  co_subscribeAndDumpKvStore(
      thrift::KeyDumpParams filter,
      std::set<std::string> selectAreas,
      std::string client = "unknown client");

  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      thrift::Publication,
      thrift::Publication>>
  co_subscribeAndGetKvStore() override;

  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      thrift::Publication,
      thrift::Publication>>
  co_subscribeAndGetKvStoreFiltered(
      std::unique_ptr<thrift::KeyDumpParams> filter) override;

  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      std::vector<thrift::Publication>,
      thrift::Publication>>
  co_subscribeAndGetAreaKvStores(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::set<std::string>> selectAreas) override;

  folly::SemiFuture<apache::thrift::ResponseAndServerStream<
      thrift::RouteDatabase,
      thrift::RouteDatabaseDelta>>
  semifuture_subscribeAndGetFib() override;

  folly::SemiFuture<apache::thrift::ResponseAndServerStream<
      thrift::RouteDatabaseDetail,
      thrift::RouteDatabaseDeltaDetail>>
  semifuture_subscribeAndGetFibDetail() override;

  // Long poll support
  folly::SemiFuture<bool> semifuture_longPollKvStoreAdj(
      std::unique_ptr<thrift::KeyVals> snapshot) override;

  folly::SemiFuture<bool> semifuture_longPollKvStoreAdjArea(
      std::unique_ptr<std::string> area,
      std::unique_ptr<thrift::KeyVals> snapshot) override;

  /*
   *
   * LinkMonitor APIs
   *
   */

  folly::SemiFuture<folly::Unit> semifuture_setNodeOverload() override;
  folly::SemiFuture<folly::Unit> semifuture_unsetNodeOverload() override;

  folly::SemiFuture<folly::Unit> semifuture_setInterfaceOverload(
      std::unique_ptr<std::string> interfaceName) override;
  folly::SemiFuture<folly::Unit> semifuture_unsetInterfaceOverload(
      std::unique_ptr<std::string> interfaceName) override;

  folly::SemiFuture<folly::Unit> semifuture_setInterfaceMetric(
      std::unique_ptr<std::string> interfaceName,
      int32_t overrideMetric) override;
  folly::SemiFuture<folly::Unit> semifuture_unsetInterfaceMetric(
      std::unique_ptr<std::string> interfaceName) override;

  folly::SemiFuture<folly::Unit> semifuture_setNodeInterfaceMetricIncrement(
      int32_t metricIncrementVal) override;
  folly::SemiFuture<folly::Unit> semifuture_unsetNodeInterfaceMetricIncrement()
      override;

  folly::SemiFuture<folly::Unit> semifuture_setInterfaceMetricIncrement(
      std::unique_ptr<std::string> interfaceName,
      int32_t metricIncrementVal) override;
  folly::SemiFuture<folly::Unit> semifuture_unsetInterfaceMetricIncrement(
      std::unique_ptr<std::string> interfaceName) override;
  folly::SemiFuture<folly::Unit> semifuture_setInterfaceMetricIncrementMulti(
      std::unique_ptr<std::vector<std::string>> interfaces,
      int32_t metricIncrementVal) override;
  folly::SemiFuture<folly::Unit> semifuture_unsetInterfaceMetricIncrementMulti(
      std::unique_ptr<std::vector<std::string>> interfaces) override;

  folly::SemiFuture<folly::Unit> semifuture_setAdjacencyMetric(
      std::unique_ptr<std::string> interfaceName,
      std::unique_ptr<std::string> adjNodeName,
      int32_t overrideMetric) override;
  folly::SemiFuture<folly::Unit> semifuture_unsetAdjacencyMetric(
      std::unique_ptr<std::string> interfaceName,
      std::unique_ptr<std::string> adjNodeName) override;

  folly::SemiFuture<std::unique_ptr<thrift::DumpLinksReply>>
  semifuture_getInterfaces() override;

  folly::SemiFuture<std::unique_ptr<thrift::AdjacencyDatabase>>
  semifuture_getLinkMonitorAdjacencies() override;

  /*
   * DEPRECATED. Perfer getLinkMonitorAreaAdjacenciesFiltered to return the
   * areas as well.
   */
  folly::SemiFuture<std::unique_ptr<std::vector<thrift::AdjacencyDatabase>>>
  semifuture_getLinkMonitorAdjacenciesFiltered(
      std::unique_ptr<thrift::AdjacenciesFilter> filter) override;

  folly::SemiFuture<std::unique_ptr<
      std::map<std::string, std::vector<thrift::AdjacencyDatabase>>>>
  semifuture_getLinkMonitorAreaAdjacenciesFiltered(
      std::unique_ptr<thrift::AdjacenciesFilter> filter) override;

  // Explicitly override blocking API call as no ASYNC needed
  void getOpenrVersion(thrift::OpenrVersions& openrVersion) override;
  void getBuildInfo(thrift::BuildInfo& buildInfo) override;

  /*
   *
   * PersistentStore APIs
   *
   */

  folly::SemiFuture<folly::Unit> semifuture_setConfigKey(
      std::unique_ptr<std::string> key,
      std::unique_ptr<std::string> value) override;

  folly::SemiFuture<folly::Unit> semifuture_eraseConfigKey(
      std::unique_ptr<std::string> key) override;

  folly::SemiFuture<std::unique_ptr<std::string>> semifuture_getConfigKey(
      std::unique_ptr<std::string> key) override;

  /*
   *
   * RibPolicy APIs
   *
   */

  folly::SemiFuture<folly::Unit> semifuture_setRibPolicy(
      std::unique_ptr<thrift::RibPolicy> policy) override;

  folly::SemiFuture<std::unique_ptr<thrift::RibPolicy>>
  semifuture_getRibPolicy() override;

  folly::SemiFuture<folly::Unit> semifuture_clearRibPolicy() override;

  /*
   *
   * APIs to expose state of private variables
   *
   */

  inline size_t
  getNumKvStorePublishers() {
    return kvStorePublishers_.wlock()->size();
  }

  inline size_t
  getNumKvStoreStreams() {
    return kvStoreStreams_->size();
  }

  inline size_t
  getNumKvStoreSnapshotsInFlight() {
    return kvStoreStreams_->snapshotsInFlight();
  }

  // KvStore queue streams that have not ended, registered or not.
  inline size_t
  getNumOpenKvStoreStreams() {
    return kvStoreStreams_->openStreams();
  }

  size_t
  getNumOpenFibStreams() const {
    return fibStreams_->openStreams();
  }

  void closeExpiredFibConnectionsForTest(
      std::chrono::steady_clock::time_point now);

  // Thread-safe; applies to later subscriptions and publications.
  inline void
  setKvStoreStreamLimitsForTest(KvStoreStreamLimits limits) {
    *kvStoreStreamLimits_.wlock() = limits;
  }

  // Streams closed at the per-stream limit.
  inline int64_t
  getNumKvStoreStreamOverflowDrops() {
    return kvStoreStreams_->overflowDrops();
  }

  /*
   * Fires the KvStore stream stats timer now, on the ctrl event base, and
   * waits for the callback.
   */
  void runKvStoreStreamStatsTimeoutForTest();

  // Whether the KvStore stream stats timer is scheduled. Asks the ctrl evb.
  bool isKvStoreStreamStatsTimerScheduledForTest();

  /*
   * Peer address and peer CN of a request, for stream logs. Example:
   * "[2401:db00::1]:41234 (pss.example)"; "unknown client" without a
   * connection. The request context is thread-local to the request's thread:
   * a coroutine handler reads it before its first suspension.
   */
  static std::string describeRequestClient(
      const apache::thrift::Cpp2RequestContext* requestContext);

  inline size_t
  getNumPendingLongPollReqs() {
    return longPollReqs_->size();
  }

  inline size_t
  getNumFibPublishers() {
    return isKvStoreStreamLimitsEnabled()
        ? fibStreams_->subscribers(FibStreamType::NORMAL)
        : fibPublishers_.wlock()->size();
  }

  inline size_t
  getNumFibDetailSubscribers() {
    return isKvStoreStreamLimitsEnabled()
        ? fibStreams_->subscribers(FibStreamType::DETAIL)
        : fibDetailSubscribers_.wlock()->size();
  }

  /*
   *
   * API to cleanup private variables
   *
   */
  inline void
  cleanupPendingLongPollReqs() {
    longPollReqs_->clear();
  }

 private:
  messaging::RQueue<DecisionRouteUpdate> makeFibUpdatesReader() const;
  /*
   * Returns true after overflow installs a fresh reader. The write lock keeps
   * admission out while existing streams fail and the reader is replaced;
   * recovery stops if shutdown has begun or the producer queue is closed.
   */
  bool recoverFibUpdatesReader(messaging::QueueError queueError);
  std::shared_ptr<FibStreamQueue> admitFibStream(FibStreamType type);
  FibStreamQueue::CloseConnection getFibConnectionCloser();
  /*
   * returns the single area name configured for this node or throws if not
   * eaxclty 1 area is configured
   */
  std::unique_ptr<std::string> getSingleAreaOrThrow();

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsImpl(
      std::vector<std::string> filterKeys,
      std::string area,
      std::string_view caller);

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreHashFilteredImpl(
      thrift::KeyDumpParams filter, std::string area, std::string_view caller);

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredImpl(
      thrift::KeyDumpParams filter, std::string area, std::string_view caller);

  folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
  co_getKvStorePeersImpl(std::string area);

  /*
   * Subscribes in the node's only area and returns one snapshot Publication.
   * Throws OpenrError when the node has more than one area.
   */
  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      thrift::Publication,
      thrift::Publication>>
  co_subscribeAndDumpKvStoreHelper(
      thrift::KeyDumpParams filter, std::string client);

  void processPublication(thrift::Publication&& pub);

  /*
   * The KvStore stream stats timer callback, on the ctrl event base: checks
   * for slow clients, refreshes the stream gauges, and schedules the next
   * check until stop().
   */
  void onKvStoreStreamStatsTimeout();

  // enable_ctrl_thrift_server_limits; false without a Config.
  bool isKvStoreStreamLimitsEnabled() const;

  /*
   * Admits a queue stream: checks the snapshot gate and the subscriber cap,
   * then registers the subscriber and returns its handle. Above a limit,
   * throws a Thrift LOADSHEDDING error, counts the reject by limit, and
   * registers nothing; the connection stays open.
   */
  KvStoreStreamHandle admitKvStoreStream(
      const thrift::KeyDumpParams& filter,
      const std::set<std::string>& selectAreas,
      std::string client);

  /*
   * Stream of one subscriber on the Open/R-owned queue. The frame owns
   * `handle`; its destructor removes the subscriber.
   */
  static folly::coro::AsyncGenerator<thrift::Publication&&> streamKvStore(
      KvStoreStreamHandle handle);
  /*
   * Thrift pulls only while the client has credit and socket writes stay below
   * its send quota. The frame owns the queue even before the first pull, so
   * cancellation also cleans up a stream that never started.
   */
  template <typename Delta>
  static folly::coro::AsyncGenerator<Delta&&>
  streamFib(std::shared_ptr<FibStreamQueue> queue) {
    while (true) {
      co_yield std::get<Delta>(co_await queue->pop());
    }
  }
  void authorizeConnection();
  void closeKvStorePublishers();
  void closeFibPublishers();
  void closeFibDetailSubscribers();
  void completePendingLongPollReqs();

  const std::string nodeName_;
  const folly::F14FastSet<std::string> acceptablePeerCommonNames_;

  // Pointers to Open/R modules
  OpenrEventBase* ctrlEvb_{nullptr};
  Decision* decision_{nullptr};
  Fib* fib_{nullptr};
  KvStore<thrift::OpenrCtrlCppAsyncClient>* kvStore_{nullptr};
  LinkMonitor* linkMonitor_{nullptr};
  Monitor* monitor_{nullptr};
  PersistentStore* configStore_{nullptr};
  PrefixManager* prefixManager_{nullptr};
  Spark* spark_{nullptr};
  std::shared_ptr<const Config> config_;
  Dispatcher* dispatcher_{nullptr};

  // Publisher token (monotonically increasing) for all publishers
  std::atomic<int64_t> publisherToken_{0};

  // Active kvstore snoop publishers
  folly::Synchronized<
      folly::F14FastMap<int64_t, std::unique_ptr<KvStorePublisher>>>
      kvStorePublishers_;

  // Open/R-owned KvStore stream queues (enable_ctrl_thrift_server_limits)
  const std::shared_ptr<KvStoreStreamRegistry> kvStoreStreams_{
      std::make_shared<KvStoreStreamRegistry>()};
  /*
   * Read on Thrift threads (admission) and on the ctrl event base (fan-out);
   * tests replace it.
   */
  folly::Synchronized<KvStoreStreamLimits> kvStoreStreamLimits_{
      KvStoreStreamLimits{
          .maxSnapshotsInFlight = Constants::kKvStoreStreamMaxSnapshotsInFlight,
          .maxSubscribers = Constants::kKvStoreStreamMaxSubscribers,
          .maxQueueBytes = Constants::kKvStoreStreamQueueMaxBytes,
          .maxTotalBytes = Constants::kKvStoreStreamTotalMaxBytes,
          .mergeBytes = Constants::kKvStoreStreamMergeBytes,
          .mergeExitBytes = Constants::kKvStoreStreamMergeExitBytes,
          .slowClientBytes = Constants::kKvStoreStreamSlowClientBytes,
          .slowClientDuration = Constants::kKvStoreStreamSlowClientDuration}};
  /*
   * With enable_ctrl_thrift_server_limits, fires every
   * Constants::kKvStoreStreamStatsInterval on the ctrl event base. Scheduled
   * in the constructor, before the event base runs; then fired, rescheduled
   * and cancelled (stop()) only on the event base.
   */
  std::unique_ptr<folly::AsyncTimeout> kvStoreStreamStatsTimer_;

  std::shared_ptr<FibStreamRegistry> fibStreams_{
      std::make_shared<FibStreamRegistry>()};
  /*
   * Serializes subscription admission with replacement of an overflowed
   * reader. The producer changes the reader's terminal state at enqueue time;
   * admission checks that state while holding this lock.
   */
  folly::Synchronized<std::optional<messaging::RQueue<DecisionRouteUpdate>>>
      fibUpdatesReader_;
  const FibStreamLimits fibStreamLimits_{
      Constants::kFibStreamMaxSubscribers,
      Constants::kFibStreamQueueMaxBytes,
      Constants::kFibStreamQueueMaxMessages};

  // Active Fib streaming publishers
  folly::Synchronized<folly::F14FastMap<
      int64_t,
      apache::thrift::ServerStreamPublisher<thrift::RouteDatabaseDelta>>>
      fibPublishers_;

  // Active Fib Detail streaming publishers
  folly::Synchronized<folly::F14FastMap<int64_t, FibStreamSubscriber>>
      fibDetailSubscribers_;

  /*
   * pending longPoll requests from clients, which consists of
   * 1). promise; 2). timestamp when req received on server
   */
  std::atomic<int64_t> pendingRequestId_{0};
  folly::ImplicitSynchronized<folly::F14FastMap<
      std::string /* area */,
      folly::F14FastMap<int64_t, std::pair<folly::Promise<bool>, int64_t>>>>
      longPollReqs_;

  // Set by stop(); checked under the longPollReqs_ lock before parking
  std::atomic<bool> stopping_{false};

  // fiber task future hold for kvStore update, fib update reader's
  std::vector<folly::Future<folly::Unit>> workers_;
}; // class OpenrCtrlHandler
} // namespace openr
