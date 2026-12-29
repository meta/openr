/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <cctype>

#include <fb303/ServiceData.h>
#include <folly/compression/Compression.h>
#include <folly/io/async/SSLContext.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/GeneratedCodeHelper.h>

#include <openr/common/Constants.h>
#include <openr/common/EventLogger.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/OpenrProfiler.h>
#include <openr/common/Types.h>
#include <openr/if/gen-cpp2/KvStore_types.h>

namespace fb303 = facebook::fb303;

namespace openr::detail {
/*
 * Callback for pre-serialized flood RPCs. Resolves a Promise<Unit> on
 * response/error and self-deletes (standard thrift callback pattern).
 */
class FloodResponseCallback final
    : public apache::thrift::RequestClientCallback {
 public:
  explicit FloodResponseCallback(folly::Promise<folly::Unit>&& promise)
      : promise_(std::move(promise)) {}

  void
  onResponse(apache::thrift::ClientReceiveState&& /*state*/) noexcept override {
    promise_.setValue(folly::Unit{});
    delete this;
  }

  void
  onResponseError(folly::exception_wrapper ew) noexcept override {
    promise_.setException(std::move(ew));
    delete this;
  }

 private:
  folly::Promise<folly::Unit> promise_;
};

/*
 * Classify a KvStore thrift RPC failure as a receive timeout: the peer did not
 * reply within kServiceProcTimeout. The Rocket client reports that expiry as a
 * bare TTransportException::TIMED_OUT ("TTransportException: Timed out").
 *
 * TIMED_OUT also carries connection-setup timeouts, which stay in the generic
 * thrift-failure counters: socket and SSL connect timeouts converted from
 * AsyncSocketException ("connect timed out after 500ms", "SSL connect timed
 * out after 1000ms") and the Rocket setup timeout ("Server version not
 * reported"). TApplicationException::TIMEOUT is the peer's server shedding
 * the request (QUEUE_TIMEOUT, TASK_EXPIRED), not a client receive timeout.
 */
inline bool
isTimeoutException(const folly::exception_wrapper& ew) {
  const auto* ex =
      ew.get_exception<apache::thrift::transport::TTransportException>();
  if (!ex ||
      ex->getType() !=
          apache::thrift::transport::TTransportException::TIMED_OUT) {
    return false;
  }
  std::string msg = ex->what();
  std::transform(msg.begin(), msg.end(), msg.begin(), [](unsigned char c) {
    return std::tolower(c);
  });
  return msg.find("connect timed out") == std::string::npos &&
      msg.find("server version not reported") == std::string::npos;
}
} // namespace openr::detail

namespace openr {

template <class ClientType>
KvStore<ClientType>::KvStore(
    // initializers for immutable state
    messaging::ReplicateQueue<KvStorePublication>& kvStoreUpdatesQueue,
    messaging::RQueue<PeerEvent> peerUpdatesQueue,
    messaging::RQueue<KeyValueRequest> kvRequestQueue,
    messaging::ReplicateQueue<LogSample>& logSampleQueue,
    const folly::F14FastSet<std::string>& areaIds,
    const thrift::KvStoreConfig& kvStoreConfig,
    std::optional<FabricConfig> fabricConfig)
    : kvParams_(
          kvStoreConfig,
          kvStoreUpdatesQueue,
          logSampleQueue,
          std::move(fabricConfig)) {
  // Schedule periodic timer for counters submission
  counterUpdateTimer_ = folly::AsyncTimeout::make(*getEvb(), [this]() noexcept {
    for (auto& [key, val] : getGlobalCounters()) {
      fb303::fbData->setCounter(key, val);
    }
    counterUpdateTimer_->scheduleTimeout(Constants::kCounterSubmitInterval);
  });
  counterUpdateTimer_->scheduleTimeout(Constants::kCounterSubmitInterval);

  // Get optional ip_tos from the config
  kvParams_.maybeIpTos = kvStoreConfig.ip_tos().to_optional();
  if (kvParams_.maybeIpTos.has_value()) {
    XLOGF(
        INFO,
        "Set IP_TOS: {} for node: {}",
        kvParams_.maybeIpTos.value(),
        *kvStoreConfig.node_name());
  }
  if (*kvStoreConfig.sync_initial_backoff_ms() <= 0) {
    XLOGF(
        INFO,
        "non-zero sync initial backoff ms {}, re-setting to {}",
        *kvStoreConfig.sync_initial_backoff_ms(),
        std::chrono::milliseconds(Constants::kKvstoreSyncInitialBackoff)
            .count());

    kvParams_.syncInitialBackoff = Constants::kKvstoreSyncInitialBackoff;
  } else {
    kvParams_.syncInitialBackoff =
        std::chrono::milliseconds(*kvStoreConfig.sync_initial_backoff_ms());
  }

  if (*kvStoreConfig.sync_max_backoff_ms() <
      std::chrono::milliseconds(kvParams_.syncInitialBackoff).count()) {
    if (kvParams_.syncInitialBackoff < Constants::kKvstoreSyncMaxBackoff) {
      kvParams_.syncMaxBackoff = Constants::kKvstoreSyncMaxBackoff;
    } else {
      // to be tuned if this case is of interest
      kvParams_.syncMaxBackoff = (kvParams_.syncInitialBackoff * 2);
    }

    XLOGF(
        INFO,
        "sync max backoff ms {} less than initial backoff, re-setting to {}",
        *kvStoreConfig.sync_max_backoff_ms(),
        kvParams_.syncMaxBackoff.count());
  } else {
    kvParams_.syncMaxBackoff =
        std::chrono::milliseconds(*kvStoreConfig.sync_max_backoff_ms());
  }

  if (kvStoreConfig.kvstore_sync_timeout_ms().has_value()) {
    XLOGF(
        INFO,
        "Set kvStoreSyncTimer_ with timeout {}",
        *kvStoreConfig.kvstore_sync_timeout_ms());
    kvParams_.kvStoreSyncTimeout =
        std::chrono::milliseconds(*kvStoreConfig.kvstore_sync_timeout_ms());

    kvStoreSyncTimer_ = folly::AsyncTimeout::make(*getEvb(), [this]() noexcept {
      XLOG(INFO, "kvStoreSync Timer expired");
      initZeroPeersKvStores();
    });
    kvStoreSyncTimer_->scheduleTimeout(kvParams_.kvStoreSyncTimeout.count());
  }

  if (kvStoreConfig.self_adjacency_timeout_ms().has_value()) {
    kvParams_.selfAdjSyncTimeout =
        std::chrono::milliseconds(*kvStoreConfig.self_adjacency_timeout_ms());
  } else {
    auto ret =
        thrift::KvStore_constants::InitializationEventTimeDuration().find(
            thrift::InitializationEventTimeLabels::
                ADJACENCY_DB_SYNCED_TIMEOUT_MS);
    /*
     * We are already picking up default value, if that method also fails then
     * where do we go? no where.. assert in that case
     */
    CHECK(
        ret !=
        thrift::KvStore_constants::InitializationEventTimeDuration().end());
    kvParams_.selfAdjSyncTimeout = std::chrono::milliseconds(ret->second);
  }

  XLOGF(
      INFO,
      "Initial backoff {} and Max backoff {}",
      kvParams_.syncInitialBackoff.count(),
      kvParams_.syncMaxBackoff.count());

  XLOGF(
      INFO,
      "[KvStoreParams] nodeId={}, keyTtlMs={}, ttlDecrMs={}, "
      "syncInitialBackoffMs={}, syncMaxBackoffMs={}, selfAdjSyncTimeoutMs={}, "
      "kvStoreSyncTimeoutMs={}, ipTos={}, enableSecureThriftClient={}, "
      "enableFloodPubPreCompression={}, x509CertPath={}, x509KeyPath={}, "
      "x509CaPath={}, hasFloodRate={}, hasFilters={}, hasFabricConfig={}",
      kvParams_.nodeId,
      kvParams_.keyTtl.count(),
      kvParams_.ttlDecr.count(),
      kvParams_.syncInitialBackoff.count(),
      kvParams_.syncMaxBackoff.count(),
      kvParams_.selfAdjSyncTimeout.count(),
      kvParams_.kvStoreSyncTimeout.count(),
      kvParams_.maybeIpTos.value_or(-1),
      kvParams_.enable_secure_thrift_client,
      kvParams_.enable_flood_pub_pre_compression,
      kvParams_.x509_cert_path.value_or("unset"),
      kvParams_.x509_key_path.value_or("unset"),
      kvParams_.x509_ca_path.value_or("unset"),
      kvParams_.floodRate.has_value(),
      kvParams_.filters.has_value(),
      kvParams_.fabricConfig.has_value());

  {
    auto fiber = addFiberTaskFuture([q = std::move(peerUpdatesQueue),
                                     this]() mutable noexcept {
      XLOG(DBG1, "Starting peer-updates task");
      while (true) {
        auto maybePeerUpdate = q.get(); // perform read
        if (maybePeerUpdate.hasError()) {
          break;
        }
        try {
          processPeerUpdates(std::move(maybePeerUpdate).value());
        } catch (const std::exception& ex) {
          XLOGF(
              ERR, "Failed to process peer request. Exception: {}", ex.what());
        }
      }
      XLOG(DBG1, "[Exit] Peer-updates task finished");
    });
    kvStoreWorkers_.emplace_back(std::move(fiber));

    /*
     * Schedule initial timer for cap on self originated keys updates
     * this is one shot timer
     */
    initialSelfOriginatedKeysTimer_ =
        folly::AsyncTimeout::make(*getEvb(), [this]() noexcept {
          XLOG(DBG1, "[Exit] initial self originated keys timer expired");
          initialSelfOriginatedKeysSynced();
        });
    initialSelfOriginatedKeysTimer_->scheduleTimeout(
        kvParams_.selfAdjSyncTimeout.count());
  }

  {
    auto fiber = addFiberTaskFuture(
        [kvQueue = std::move(kvRequestQueue), this]() mutable noexcept {
          XLOG(DBG1, "Starting kv-requests task");
          while (true) {
            auto maybeKvRequest = kvQueue.get(); // perform read
            if (maybeKvRequest.hasError()) {
              break;
            }
            try {
              processKeyValueRequest(std::move(maybeKvRequest).value());
            } catch (const std::exception& ex) {
              XLOGF(
                  ERR,
                  "Failed to process key-value request. Exception: {}",
                  ex.what());
            }
          }
          XLOG(DBG1, "[Exit] Kv-requests task finished");
        });
    kvStoreWorkers_.emplace_back(std::move(fiber));
  }

  initGlobalCounters();

  // create KvStoreDb instances
  for (auto const& area : areaIds) {
    kvStoreDb_.emplace(
        std::piecewise_construct,
        std::forward_as_tuple(area),
        std::forward_as_tuple(
            this,
            kvParams_,
            area,
            *kvStoreConfig.node_name(),
            std::bind(&KvStore::initialKvStoreDbSynced, this),
            std::bind(&KvStore::initialSelfOriginatedKeysSynced, this)));
  }
}

template <class ClientType>
void
KvStore<ClientType>::stop() {
  const auto num = kvStoreDb_.size();

  XLOGF(
      DBG1,
      "[Exit] Stopping {} kvStoreDbs with {} tasks.",
      num,
      getFiberTaskNum());

  /*
   * NOTE: mark each individual kvStoreDb terminated and cleanup:
   *  - AsyncThrottle
   *  - AsyncTimeout
   *  - release all KvStorePeer and thrift client resource
   *  -etc.
   */
  for (auto& [area, kvDb] : kvStoreDb_) {
    kvDb.stop();
  }

  XLOGF(DBG1, "[Exit] Successfully stop {} kvStoreDbs", num);

  // waits for all child fibers to complete
  folly::collectAll(kvStoreWorkers_.begin(), kvStoreWorkers_.end()).get();

  // NOTE: folly::AsyncTimeout and AsyncThrottle must be tear-down in evb loop
  getEvb()->runImmediatelyOrRunInEventBaseThreadAndWait(
      [this]() { counterUpdateTimer_.reset(); });

  // Invoke stop method of super class
  OpenrEventBase::stop();

  XLOGF(
      DBG1,
      "[Exit] Successfully stopped KvStore evb along with {} kvStoreDb.",
      num);
}

template <class ClientType>
KvStoreDb<ClientType>&
KvStore<ClientType>::getAreaDbOrThrow(
    std::string const& areaId, std::string const& caller) {
  auto search = kvStoreDb_.find(areaId);
  if (kvStoreDb_.end() == search) {
    XLOGF(
        WARNING, "Area {} requested but not configured for this node.", areaId);

    /*
     * ATTN: AreaId "0" a special area that is treated as the wildcard area.
     * We will still do FULL_SYNC if:
     *  1) We are ONLY configured with single areaId "0";
     *  2) We are ONLY configured with single areaId(may NOT be "0") and
     *     with areaId "0" from peer's sync request;
     */
    const auto defaultArea = Constants::kDefaultArea.toString();
    if (kvStoreDb_.size() == 1 &&
        (kvStoreDb_.count(defaultArea) || areaId == defaultArea)) {
      XLOGF(
          INFO,
          "Falling back to my single area: {}",
          kvStoreDb_.begin()->first);
      fb303::fbData->addStatValue(
          fmt::format("kvstore.default_area_compatibility.{}", caller),
          1,
          fb303::COUNT);
      return kvStoreDb_.begin()->second;
    } else {
      throw thrift::KvStoreError(fmt::format("Invalid area: {}", areaId));
    }
  }
  return search->second;
}

template <class ClientType>
void
KvStore<ClientType>::processKeyValueRequest(KeyValueRequest&& kvRequest) {
  // get area across different variants of KeyValueRequest
  const auto& area = std::visit(
      [](auto&& request) -> AreaId { return request.getArea(); }, kvRequest);

  try {
    auto& kvStoreDb = getAreaDbOrThrow(area, "processKeyValueRequest");
    if (auto pPersistKvRequest =
            std::get_if<PersistKeyValueRequest>(&kvRequest)) {
      kvStoreDb.persistSelfOriginatedKey(
          pPersistKvRequest->getKey(), pPersistKvRequest->getValue());
    } else if (
        auto pSetKvRequest = std::get_if<SetKeyValueRequest>(&kvRequest)) {
      kvStoreDb.setSelfOriginatedKey(
          pSetKvRequest->getKey(),
          pSetKvRequest->getValue(),
          pSetKvRequest->getVersion());
    } else if (
        auto pClearKvRequest = std::get_if<ClearKeyValueRequest>(&kvRequest)) {
      if (pClearKvRequest->getSetValue()) {
        kvStoreDb.unsetSelfOriginatedKey(
            pClearKvRequest->getKey(), pClearKvRequest->getValue());
      } else {
        kvStoreDb.eraseSelfOriginatedKey(pClearKvRequest->getKey());
      }
    } else {
      XLOG(
          ERR,
          "Error processing key value request. Request type not recognized.");
    }
  } catch (thrift::KvStoreError const&) {
    XLOGF(ERR, " Failed to find area {} in kvStoreDb_.", area.t);
  }
}

template <class ClientType>
messaging::RQueue<KvStorePublication>
KvStore<ClientType>::getKvStoreUpdatesReader() {
  return kvParams_.kvStoreUpdatesQueue.getReader();
}

/*
 * In OpenR initialization process, first PeerEvent publishment from
 * LinkMonitor includes peers in all areas. However, KvStore could receive
 * empty peers in one configured area in following scenarios,
 * - The device is running in standalone mode,
 * - The configured area just spawns without any peer yet.
 * In order to make KvStore converge in initialization process, KvStoreDb
 * with no peers in the area is treated as syncing completed. Otherwise,
 * 'initialKvStoreDbSynced()' will not publish kvStoreSynced signal, and
 * downstream modules cannot proceed to complete initialization.
 */
template <class ClientType>
void
KvStore<ClientType>::initZeroPeersKvStores() {
  for (auto& [area, kvStoreDb] : kvStoreDb_) {
    if (kvStoreDb.getPeerCnt() != 0) {
      continue;
    }

    XLOGF(INFO, "[Initialization] Received 0 peers in area {}.", area);
    kvStoreDb.processInitializationEvent();
  }
}

template <class ClientType>
void
KvStore<ClientType>::processPeerUpdates(PeerEvent&& event) {
  OPENR_PROFILE("KvStore::processPeerUpdates");
  for (const auto& [area, areaPeerEvent] : event) {
    // Event can contain peerAdd/peerDel simultaneously
    if (!areaPeerEvent.peersToAdd.empty()) {
      semifuture_addUpdateKvStorePeers(area, areaPeerEvent.peersToAdd).get();
      if (isKvStoreSyncTimerScheduled()) {
        kvStoreSyncTimer_->cancelTimeout();
      }
    }
    if (!areaPeerEvent.peersToDel.empty()) {
      semifuture_deleteKvStorePeers(area, areaPeerEvent.peersToDel).get();
      if (isKvStoreSyncTimerScheduled()) {
        kvStoreSyncTimer_->cancelTimeout();
      }
    }
  }

  if ((!initialSyncSignalSent_)) {
    /**
     * This whole block is applicable to only case when node has not
     * learned any peers yet
     *
     * Do not declare KVSTORE_SYNCED pre-maturely. In use-cases, it may
     * take longer to learn peers during initialization. Allow them to
     * not declare KVSTORE_SYNCED at-least until configurable timeout
     * if no peers learned.
     */
    if (isKvStoreSyncTimerScheduled()) {
      return;
    }

    initZeroPeersKvStores();
  }
}

template <class ClientType>
thrift::Publication
KvStore<ClientType>::getKvStoreKeyValsImpl(
    std::string const& area,
    thrift::KeyGetParams const& keyGetParams,
    std::string const& caller) {
  auto& kvStoreDb = getAreaDbOrThrow(area, caller);
  auto thriftPub = kvStoreDb.getKeyVals(*keyGetParams.keys());
  updatePublicationTtl(
      kvStoreDb.getTtlCountdownQueue(), kvParams_.ttlDecr, thriftPub, false);
  return thriftPub;
}

template <class ClientType>
folly::coro::movable_task<thrift::Publication>
KvStore<ClientType>::co_getKvStoreKeyValsInternal(
    std::string area, thrift::KeyGetParams keyGetParams) {
  co_return getKvStoreKeyValsImpl(area, keyGetParams, __FUNCTION__);
}

template <class ClientType>
folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
KvStore<ClientType>::co_getKvStoreKeyVals(
    std::string area, thrift::KeyGetParams keyGetParams) {
  XLOGF(DBG3, "Get key requested for AREA: {}", area);
  try {
    auto result = co_await co_withExecutor(
        getEvb(), co_getKvStoreKeyValsInternal(area, std::move(keyGetParams)));
    co_return std::make_unique<thrift::Publication>(std::move(result));
  } catch (thrift::KvStoreError const& e) {
    XLOGF(
        ERR, "{} got exception: {} for area {}", __FUNCTION__, e.what(), area);
    throw;
  }
}

template <class ClientType>
folly::SemiFuture<std::unique_ptr<SelfOriginatedKeyVals>>
KvStore<ClientType>::semifuture_dumpKvStoreSelfOriginatedKeys(
    std::string area) {
  folly::Promise<std::unique_ptr<SelfOriginatedKeyVals>> p;
  auto sf = p.getSemiFuture();
  runInEventBaseThread([this, p = std::move(p), area]() mutable {
    XLOGF(DBG3, "Dump self originated key-vals for AREA: {}", area);
    try {
      auto& kvStoreDb =
          getAreaDbOrThrow(area, "semifuture_dumpKvStoreSelfOriginatedKeys");
      // track self origin key-val dump calls
      fb303::fbData->addStatValue(
          "kvstore.cmd_self_originated_key_dump", 1, fb303::COUNT);

      auto keyVals = kvStoreDb.getSelfOriginatedKeyVals();
      p.setValue(std::make_unique<SelfOriginatedKeyVals>(keyVals));
    } catch (thrift::KvStoreError const& e) {
      p.setException(e);
    }
  });
  return sf;
}

template <class ClientType>
std::unique_ptr<std::vector<thrift::Publication>>
KvStore<ClientType>::dumpKvStoreKeysImpl(
    thrift::KeyDumpParams keyDumpParams,
    const std::set<std::string>& selectAreas) {
  const auto senderStr =
      (keyDumpParams.senderId().has_value() ? keyDumpParams.senderId().value()
                                            : kEmptyString);
  if (XLOG_IS_ON(DBG3)) {
    const auto areaStr =
        (selectAreas.empty()
             ? "default areas."
             : fmt::format("areas: {}", folly::join(", ", selectAreas)));
    XLOGF(
        DBG3,
        "Dump all keys requested for {}, by sender: {}",
        areaStr,
        senderStr);
  }

  auto result = std::make_unique<std::vector<thrift::Publication>>();
  for (auto& area : selectAreas) {
    try {
      auto& kvStoreDb = getAreaDbOrThrow(area, "dumpKvStoreKeys");
      fb303::fbData->addStatValue("kvstore.cmd_key_dump", 1, fb303::COUNT);

      /*
       * KvStoreFilters contains `thrift::FilterOperator`
       * Default to thrift::FilterOperator::OR
       */
      thrift::FilterOperator oper = thrift::FilterOperator::OR;
      if (keyDumpParams.oper().has_value()) {
        oper = *keyDumpParams.oper();
      }

      thrift::Publication thriftPub;
      try {
        const auto keyPrefixMatch = KvStoreFilters(
            *keyDumpParams.keys(),
            *keyDumpParams.originatorIds(),
            oper,
            kvParams_.fabricConfig,
            senderStr);
        thriftPub = dumpAllWithFilters(
            area,
            kvStoreDb.getKeyValueMap(),
            keyPrefixMatch,
            *keyDumpParams.doNotPublishValue());
      } catch (RegexSetException const& err) {
        XLOGF(
            ERR,
            "Fail to create KvStoreFilters with exception: {}. Dump without filter",
            folly::exceptionStr(err));
        const auto keyPrefixMatch = KvStoreFilters(
            {},
            *keyDumpParams.originatorIds(),
            oper,
            kvParams_.fabricConfig,
            senderStr);
        thriftPub = dumpAllWithFilters(
            area,
            kvStoreDb.getKeyValueMap(),
            keyPrefixMatch,
            *keyDumpParams.doNotPublishValue());
      }

      if (keyDumpParams.keyValHashes().has_value()) {
        thriftPub = dumpDifference(
            area,
            *thriftPub.keyVals(),
            keyDumpParams.keyValHashes().value(),
            KvStoreFilters(
                {},
                {},
                thrift::FilterOperator::OR,
                kvParams_.fabricConfig,
                senderStr));
      }
      updatePublicationTtl(
          kvStoreDb.getTtlCountdownQueue(), kvParams_.ttlDecr, thriftPub);

      if (keyDumpParams.keyValHashes().has_value() &&
          (*keyDumpParams.keys()).empty()) {
        // This usually comes from neighbor nodes
        size_t numMissingKeys = 0;
        if (thriftPub.tobeUpdatedKeys().has_value()) {
          numMissingKeys = thriftPub.tobeUpdatedKeys()->size();
        }
        XLOGF(
            INFO,
            "[Thrift Sync] Processed full-sync request with {}  keyValHashes item(s). Sending {} key-vals and {} missing keys.",
            keyDumpParams.keyValHashes().value().size(),
            thriftPub.keyVals()->size(),
            numMissingKeys);
      }
      result->push_back(std::move(thriftPub));
    } catch (thrift::KvStoreError const&) {
      XLOGF(ERR, "Failed to find area {} in kvStoreDb_", area);
    }
  }
  return result;
}

template <class ClientType>
std::vector<thrift::KvStoreAreaSummary>
KvStore<ClientType>::getKvStoreAreaSummaryImpl(
    std::set<std::string> selectAreas) {
  const auto area =
      (selectAreas.empty()
           ? "all areas."
           : fmt::format("areas: {}.", folly::join(", ", selectAreas)));
  XLOGF(INFO, "KvStore Summary requested for {}", area);

  std::vector<thrift::KvStoreAreaSummary> result;
  for (auto& [area, kvStoreDb] : kvStoreDb_) {
    thrift::KvStoreAreaSummary areaSummary;

    areaSummary.area() = area;
    auto kvDbCounters = kvStoreDb.getCounters();
    areaSummary.keyValsCount() = kvDbCounters["kvstore.num_keys"];
    areaSummary.peersMap() = kvStoreDb.dumpPeers();
    areaSummary.keyValsBytes() = kvStoreDb.getKeyValsSize();

    result.emplace_back(std::move(areaSummary));
  }
  return result;
}

template <class ClientType>
folly::SemiFuture<std::unique_ptr<std::vector<thrift::Publication>>>
KvStore<ClientType>::semifuture_dumpKvStoreKeys(
    thrift::KeyDumpParams keyDumpParams, std::set<std::string> selectAreas) {
  folly::Promise<std::unique_ptr<std::vector<thrift::Publication>>> p;
  auto sf = p.getSemiFuture();
  runInEventBaseThread([this,
                        p = std::move(p),
                        selectAreas = std::move(selectAreas),
                        keyDumpParams = std::move(keyDumpParams)]() mutable {
    auto result = dumpKvStoreKeysImpl(std::move(keyDumpParams), selectAreas);
    p.setValue(std::move(result));
  });
  return sf;
}

template <class ClientType>
thrift::Publication
KvStore<ClientType>::dumpKvStoreHashesImpl(
    std::string area, thrift::KeyDumpParams keyDumpParams) {
  const auto senderStr =
      (keyDumpParams.senderId().has_value() ? keyDumpParams.senderId().value()
                                            : kEmptyString);
  XLOGF(
      DBG3,
      "Dump all hashes requested for AREA: {}, by sender: {}",
      area,
      senderStr);
  auto& kvStoreDb = getAreaDbOrThrow(area, "dumpKvStoreHashesImpl");
  fb303::fbData->addStatValue("kvstore.cmd_hash_dump", 1, fb303::COUNT);
  std::set<std::string> originatorIdList{};
  KvStoreFilters kvFilters{
      *keyDumpParams.keys(),
      originatorIdList,
      thrift::FilterOperator::OR,
      kvParams_.fabricConfig,
      senderStr};
  auto thriftPub =
      dumpHashWithFilters(area, kvStoreDb.getKeyValueMap(), kvFilters);
  updatePublicationTtl(
      kvStoreDb.getTtlCountdownQueue(), kvParams_.ttlDecr, thriftPub);
  return thriftPub;
}

template <class ClientType>
folly::coro::movable_task<thrift::Publication>
KvStore<ClientType>::co_dumpKvStoreHashesImpl(
    std::string area, thrift::KeyDumpParams keyDumpParams) {
  auto result =
      dumpKvStoreHashesImpl(std::move(area), std::move(keyDumpParams));
  co_return result;
}

template <class ClientType>
folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
KvStore<ClientType>::co_dumpKvStoreHashes(
    std::string area, thrift::KeyDumpParams keyDumpParams) {
  auto result = co_await co_withExecutor(
      getEvb(),
      co_dumpKvStoreHashesImpl(std::move(area), std::move(keyDumpParams)));
  co_return std::make_unique<thrift::Publication>(std::move(result));
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_setKvStoreKeyVals(
    std::string area, thrift::KeySetParams keySetParams) {
  XLOGF(
      DBG3,
      "Set key requested for AREA: {}, by sender: {}, at time: {}",
      area,
      (keySetParams.senderId().has_value() ? keySetParams.senderId().value()
                                           : ""),
      (keySetParams.timestamp_ms().has_value()
           ? folly::to<std::string>(keySetParams.timestamp_ms().value())
           : ""));
  try {
    co_await co_withExecutor(
        getEvb(), co_setKvStoreKeyValsInternal(area, std::move(keySetParams)));
  } catch (thrift::KvStoreError const& e) {
    XLOGF(
        ERR, "{} got exception: {} for area {}", __FUNCTION__, e.what(), area);
    throw;
  }
  co_return folly::Unit();
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_persistSelfOriginatedKeyInternal(
    std::string area, thrift::KeySetParams keySetParams) {
  auto& kvStoreDb = getAreaDbOrThrow(area, "co_persistSelfOriginatedKey");

  // Persist each key-value pair from keyVals
  for (const auto& [key, thriftValue] : *keySetParams.keyVals()) {
    XLOGF(
        DBG3,
        "Persist self-originated key requested for AREA: {}, key: {}",
        area,
        key);

    // Extract the value from thrift::Value
    if (!thriftValue.value().has_value()) {
      XLOGF(
          WARNING,
          "Key {} has no value in keyVals, skipping persist operation",
          key);
      continue;
    }

    // Persist the key-value pair
    kvStoreDb.persistSelfOriginatedKey(key, *thriftValue.value());
  }

  co_return folly::Unit();
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_persistSelfOriginatedKey(
    std::string area, thrift::KeySetParams keySetParams) {
  XLOGF(
      WARNING,
      "PersistSelfOriginatedKey request for AREA: {}, by sender: {}, at time: {}",
      area,
      (keySetParams.senderId().has_value() ? keySetParams.senderId().value()
                                           : ""),
      (keySetParams.timestamp_ms().has_value()
           ? folly::to<std::string>(keySetParams.timestamp_ms().value())
           : ""));
  try {
    co_await co_withExecutor(
        getEvb(),
        co_persistSelfOriginatedKeyInternal(area, std::move(keySetParams)));
  } catch (thrift::KvStoreError const& e) {
    XLOGF(
        ERR, "{} got exception: {} for area {}", __FUNCTION__, e.what(), area);
    throw;
  }
  co_return folly::Unit();
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_unsetSelfOriginatedKeyInternal(
    std::string area, thrift::KeySetParams keySetParams) {
  auto& kvStoreDb = getAreaDbOrThrow(area, "co_unsetSelfOriginatedKey");

  // Unset each key-value pair from keyVals
  for (const auto& [key, thriftValue] : *keySetParams.keyVals()) {
    XLOGF(
        DBG3,
        "Unset self-originated key requested for AREA: {}, key: {}",
        area,
        key);

    // Extract the value from thrift::Value
    if (!thriftValue.value().has_value()) {
      XLOGF(
          WARNING,
          "Key {} has no value in keyVals, skipping unset operation",
          key);
      continue;
    }

    // Unset the key-value pair
    kvStoreDb.unsetSelfOriginatedKey(key, *thriftValue.value());
  }

  co_return folly::Unit();
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_unsetSelfOriginatedKey(
    std::string area, thrift::KeySetParams keySetParams) {
  XLOGF(
      WARNING,
      "UnsetSelfOriginatedKey request for AREA: {}, by sender: {}, at time: {}",
      area,
      (keySetParams.senderId().has_value() ? keySetParams.senderId().value()
                                           : ""),
      (keySetParams.timestamp_ms().has_value()
           ? folly::to<std::string>(keySetParams.timestamp_ms().value())
           : ""));
  try {
    co_await co_withExecutor(
        getEvb(),
        co_unsetSelfOriginatedKeyInternal(area, std::move(keySetParams)));
  } catch (thrift::KvStoreError const& e) {
    XLOGF(
        ERR, "{} got exception: {} for area {}", __FUNCTION__, e.what(), area);
    throw;
  }
  co_return folly::Unit();
}

template <class ClientType>
thrift::SetKeyValsResult
KvStore<ClientType>::setKvStoreKeyValsImpl(
    std::string const& area,
    thrift::KeySetParams keySetParams,
    std::string const& caller) {
  auto& kvStoreDb = getAreaDbOrThrow(area, caller);
  return kvStoreDb.setKeyVals(
      std::move(keySetParams), false /* remote update */);
}

template <class ClientType>
folly::coro::movable_task<thrift::SetKeyValsResult>
KvStore<ClientType>::co_setKvStoreKeyValsInternal(
    std::string area, thrift::KeySetParams keySetParams) {
  co_return setKvStoreKeyValsImpl(area, std::move(keySetParams), __FUNCTION__);
}

template <class ClientType>
folly::coro::movable_task<std::unique_ptr<thrift::SetKeyValsResult>>
KvStore<ClientType>::co_setKvStoreKeyValues(
    std::string area, thrift::KeySetParams keySetParams) {
  XLOGF(
      DBG3,
      "Set key requested for AREA: {}, by sender: {}, at time: {}",
      area,
      (keySetParams.senderId().has_value() ? keySetParams.senderId().value()
                                           : ""),
      (keySetParams.timestamp_ms().has_value()
           ? folly::to<std::string>(keySetParams.timestamp_ms().value())
           : ""));
  try {
    auto result = co_await co_withExecutor(
        getEvb(), co_setKvStoreKeyValsInternal(area, std::move(keySetParams)));
    co_return std::make_unique<thrift::SetKeyValsResult>(std::move(result));
  } catch (thrift::KvStoreError const& e) {
    XLOGF(
        ERR, "{} got exception: {} for area {}", __FUNCTION__, e.what(), area);
    throw;
  }
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_injectThriftFailureInternal(
    std::string area, std::string peerName, bool isTimeout) {
  auto& kvStoreDb = getAreaDbOrThrow(area, "co_injectThriftFailure");
  kvStoreDb.processThriftFailure(
      peerName,
      Constants::kTypeFullSync.toString(), /* type */
      "injected thrift failure", /* exception string */
      std::chrono::steady_clock::now(),
      isTimeout);
  co_return folly::Unit();
}

template <class ClientType>
folly::coro::movable_task<folly::Unit>
KvStore<ClientType>::co_injectThriftFailure(
    std::string area, std::string peerName, bool isTimeout) {
  co_await co_withExecutor(
      getEvb(),
      co_injectThriftFailureInternal(
          std::move(area), std::move(peerName), isTimeout));
  co_return folly::Unit();
}

/*
 * @brief  A wrapper/helper to check if initialSelfOriginatedKeysTimer_
 *         currently scheduled or not
 *
 * @param  void
 * @return void
 */
template <class ClientType>
folly::SemiFuture<bool>
KvStore<ClientType>::semifuture_checkInitialSelfOriginatedKeysTimerScheduled() {
  folly::Promise<bool> p;
  auto sf = p.getSemiFuture();
  runInEventBaseThread([this, p = std::move(p)]() mutable {
    try {
      bool result = isInitialSelfOriginatedKeysTimerScheduled();
      p.setValue(result);
    } catch (thrift::KvStoreError const& e) {
      p.setException(e);
    }
  });
  return sf;
}

template <class ClientType>
folly::SemiFuture<std::optional<thrift::KvStorePeerState>>
KvStore<ClientType>::semifuture_getKvStorePeerState(
    std::string const& area, std::string const& peerName) {
  folly::Promise<std::optional<thrift::KvStorePeerState>> promise;
  auto sf = promise.getSemiFuture();
  runInEventBaseThread(
      [this, p = std::move(promise), peerName, area]() mutable {
        try {
          p.setValue(getAreaDbOrThrow(area, "semifuture_getKvStorePeerState")
                         .getCurrentState(peerName));
        } catch (thrift::KvStoreError const& e) {
          p.setException(e);
        }
      });
  return sf;
}

/**
 * @brief utility function to get epoch time of a given peer, from a given area,
 * when it has seen last state change
 *
 * @param area      name of area kvstore peer belongs
 * @param peerName  name of the kvstore peer
 *
 * @return folly::SemiFuture<int64_t> epoch time in ms
 */
template <class ClientType>
folly::SemiFuture<int64_t>
KvStore<ClientType>::semifuture_getKvStorePeerStateEpochTimeMs(
    std::string const& area, std::string const& peerName) {
  folly::Promise<int64_t> promise;
  auto sf = promise.getSemiFuture();
  runInEventBaseThread(
      [this, p = std::move(promise), peerName, area]() mutable {
        try {
          p.setValue(getAreaDbOrThrow(
                         area, "semifuture_getKvStorePeerStateEpochTimeMs")
                         .getCurrentStateEpochTimeMs(peerName));
        } catch (thrift::KvStoreError const& e) {
          p.setException(e);
        }
      });
  return sf;
}

/**
 * @brief utility function to get number of flaps to a specific peer (either
 * from INITIALIZED state or to INITIALIZED state)
 *
 * @param area      name of area kvstore peer belongs
 * @param peerName  name of the kvstore peer
 *
 * @return folly::SemiFuture<int32_t> number of flaps
 */
template <class ClientType>
folly::SemiFuture<int32_t>
KvStore<ClientType>::semifuture_getKvStorePeerFlaps(
    std::string const& area, std::string const& peerName) {
  folly::Promise<int32_t> promise;
  auto sf = promise.getSemiFuture();
  runInEventBaseThread(
      [this, p = std::move(promise), peerName, area]() mutable {
        try {
          p.setValue(getAreaDbOrThrow(area, "semifuture_getKvStorePeerFlaps")
                         .getCurrentFlaps(peerName));
        } catch (thrift::KvStoreError const& e) {
          p.setException(e);
        }
      });
  return sf;
}

template <class ClientType>
folly::coro::movable_task<std::vector<thrift::KvStoreAreaSummary>>
KvStore<ClientType>::co_getKvStoreAreaSummaryImpl(
    std::set<std::string> selectAreas) {
  auto result = getKvStoreAreaSummaryImpl(std::move(selectAreas));
  co_return result;
}

template <class ClientType>
folly::coro::movable_task<
    std::unique_ptr<std::vector<thrift::KvStoreAreaSummary>>>
KvStore<ClientType>::co_getKvStoreAreaSummaryInternal(
    std::set<std::string> selectAreas) {
  auto result = co_await co_withExecutor(
      getEvb(), co_getKvStoreAreaSummaryImpl(std::move(selectAreas)));
  co_return std::make_unique<std::vector<thrift::KvStoreAreaSummary>>(
      std::move(result));
}

template <class ClientType>
folly::SemiFuture<folly::Unit>
KvStore<ClientType>::semifuture_addUpdateKvStorePeers(
    std::string area, thrift::PeersMap peersToAdd) {
  folly::Promise<folly::Unit> p;
  auto sf = p.getSemiFuture();
  runInEventBaseThread([this,
                        p = std::move(p),
                        peersToAdd = std::move(peersToAdd),
                        area]() mutable {
    try {
      auto str = folly::gen::from(peersToAdd) | folly::gen::get<0>() |
          folly::gen::as<std::vector<std::string>>();

      XLOGF(
          INFO,
          "Peer addition for: [{}] in area: {}",
          folly::join(",", str),
          area);
      auto& kvStoreDb =
          getAreaDbOrThrow(area, "semifuture_addUpdateKvStorePeers");
      if (peersToAdd.empty()) {
        p.setException(
            thrift::KvStoreError(
                "Empty peerNames from peer-add request, ignoring"));
      } else {
        fb303::fbData->addStatValue("kvstore.cmd_peer_add", 1, fb303::COUNT);
        folly::F14FastMap<std::string, thrift::PeerSpec> peersToAddF14(
            peersToAdd.begin(), peersToAdd.end());
        kvStoreDb.addThriftPeers(peersToAddF14);
        p.setValue();
      }
    } catch (thrift::KvStoreError const& e) {
      p.setException(e);
    }
  });
  return sf;
}

template <class ClientType>
thrift::PeersMap
KvStore<ClientType>::getKvStorePeersImpl(
    std::string const& area, std::string const& caller) {
  XLOGF(DBG2, "Peer dump requested for AREA: {}", area);
  fb303::fbData->addStatValue("kvstore.cmd_peer_dump", 1, fb303::COUNT);
  return getAreaDbOrThrow(area, caller).dumpPeers();
}

template <class ClientType>
folly::coro::movable_task<thrift::PeersMap>
KvStore<ClientType>::co_getKvStorePeersInternal(std::string area) {
  co_return getKvStorePeersImpl(area, __FUNCTION__);
}

template <class ClientType>
folly::coro::movable_task<std::unique_ptr<thrift::PeersMap>>
KvStore<ClientType>::co_getKvStorePeers(std::string area) {
  auto result = co_await co_withExecutor(
      getEvb(), co_getKvStorePeersInternal(std::move(area)));
  co_return std::make_unique<thrift::PeersMap>(std::move(result));
}

template <class ClientType>
folly::SemiFuture<folly::Unit>
KvStore<ClientType>::semifuture_deleteKvStorePeers(
    std::string area, std::vector<std::string> peersToDel) {
  folly::Promise<folly::Unit> p;
  auto sf = p.getSemiFuture();
  runInEventBaseThread([this,
                        p = std::move(p),
                        peersToDel = std::move(peersToDel),
                        area]() mutable {
    XLOGF(
        INFO,
        "Peer deletion for: [{}] in area: {}",
        folly::join(",", peersToDel),
        area);
    try {
      auto& kvStoreDb = getAreaDbOrThrow(area, "semifuture_deleteKvStorePeers");
      if (peersToDel.empty()) {
        p.setException(
            thrift::KvStoreError(
                "Empty peerNames from peer-del request, ignoring"));
      } else {
        fb303::fbData->addStatValue("kvstore.cmd_per_del", 1, fb303::COUNT);
        kvStoreDb.delThriftPeers(peersToDel);
        p.setValue();
      }
    } catch (thrift::KvStoreError const& e) {
      p.setException(e);
    }
  });
  return sf;
}

template <class ClientType>
void
KvStore<ClientType>::initialKvStoreDbSynced() {
  for (auto& [_, kvStoreDb] : kvStoreDb_) {
    if (!kvStoreDb.getInitialSyncedWithPeers()) {
      return;
    }
  }

  if (!initialSyncSignalSent_) {
    // Publish KvStore synced signal.
    kvParams_.kvStoreUpdatesQueue.push(
        thrift::InitializationEvent::KVSTORE_SYNCED);
    initialSyncSignalSent_ = true;
    logInitializationEvent(
        "KvStore",
        thrift::InitializationEvent::KVSTORE_SYNCED,
        fmt::format(
            "KvStoreDb sync is completed in all {} areas.", kvStoreDb_.size()));
  }
}

/*
 * @brief  This is called when anyone kvStoreDb has learned
 *         initial self originated keys. This function then
 *         iterates all kvStoreDbs to see if they all have
 *         finished learning initial self originated keys.
 *         If so, a timeout timer is cancelled and a signal
 *         ADJACENCY_DB_SYNCED sent out
 *
 * @param  void
 * @return void
 */
template <class ClientType>
void
KvStore<ClientType>::initialSelfOriginatedKeysSynced() {
  if (initialSelfAdjSyncSignalSent_) {
    return;
  }

  /*
   * If initial self originated keys timer not yet expired then
   * check if every kvstore DB has learned local adjacencies.
   * Otherwise no need to check each Db, just skip to
   * initialization for ADJACENCY_DB_SYNCED
   */
  if (isInitialSelfOriginatedKeysTimerScheduled()) {
    for (auto& [_, kvStoreDb] : kvStoreDb_) {
      if (!kvStoreDb.getInitialSelfOriginatedKeysSyncCompleted()) {
        return;
      }
    }

    initialSelfOriginatedKeysTimer_->cancelTimeout();
  }

  // Publish Self Originated Keys synced signal.
  kvParams_.kvStoreUpdatesQueue.push(
      thrift::InitializationEvent::ADJACENCY_DB_SYNCED);
  initialSelfAdjSyncSignalSent_ = true;
  logInitializationEvent(
      "KvStore",
      thrift::InitializationEvent::ADJACENCY_DB_SYNCED,
      fmt::format(
          "Initial local adjacency update complete in all {} areas",
          kvStoreDb_.size()));
}

template <class ClientType>
folly::SemiFuture<std::map<std::string, int64_t>>
KvStore<ClientType>::semifuture_getCounters() {
  auto [p, f] = folly::makePromiseContract<std::map<std::string, int64_t>>();
  runInEventBaseThread([this, p = std::move(p)]() mutable { //
    p.setValue(getGlobalCounters());
  });
  return std::move(f);
}

template <class ClientType>
std::map<std::string, int64_t>
KvStore<ClientType>::getGlobalCounters() const {
  std::map<std::string, int64_t> flatCounters;
  for (auto& [_, kvDb] : kvStoreDb_) {
    auto kvDbCounters = kvDb.getCounters();
    // add up counters for same key from all kvStoreDb instances
    std::for_each(
        kvDbCounters.begin(),
        kvDbCounters.end(),
        [&](const std::pair<const std::string, int64_t>& kvDbCounter) {
          flatCounters[kvDbCounter.first] += kvDbCounter.second;
        });
  }
  return flatCounters;
}

template <class ClientType>
void
KvStore<ClientType>::initGlobalCounters() {
  /*
   * Resolved flood memory budget. Exported so outstanding_bytes is
   * interpretable -- the budget is config-driven and differs per deployment, so
   * a raw byte count says nothing about how close an area is to deferring.
   *
   * Deliberately NOT area-tagged and NOT emitted from KvStoreDb::getCounters():
   * flood_mem_budget_bytes is a single node-level config value applied
   * identically to every area, so a per-area copy would be N duplicates of one
   * constant and would wrongly imply the budget is tunable per area. Going
   * through getCounters() would also be wrong -- getGlobalCounters() sums
   * same-named counters across areas, which would report areas * budget rather
   * than the configured value.
   *
   * The state gated against it (outstanding_bytes, pending_keys, ...) IS
   * per-area, since each KvStoreDb enforces the budget independently.
   */
  fb303::fbData->setCounter(
      "kvstore.flood.budget_bytes", kvParams_.floodMemBudgetBytes);

  /*
   * [KvStore Thrift Sync]
   *
   * Initialize counters for KvStore thrift I/O monitoring, which includes:
   *  1) success/failure stats for different types of messages;
   *  2) time elapsed for different types of messages;
   *  3) etc.
   */
  fb303::fbData->addStatExportType(
      "kvstore.thrift.secure_client", fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.thrift.plaintext_client", fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.thrift.num_client_connection_failure", fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.thrift.semifuture_setKvStoreKeyVals.secure_client.failure",
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.thrift.semifuture_getKvStoreKeyValsFilteredArea.secure_client.failure",
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format("kvstore.thrift.num_{}", Constants::kTypeFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_success", Constants::kTypeFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_failure", Constants::kTypeFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_timeout", Constants::kTypeFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format("kvstore.thrift.num_{}", Constants::kTypeFloodPub.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_success", Constants::kTypeFloodPub.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_failure", Constants::kTypeFloodPub.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_timeout", Constants::kTypeFloodPub.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}",
          Constants::kTypeFinalizedFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_success",
          Constants::kTypeFinalizedFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_failure",
          Constants::kTypeFinalizedFullSync.toString()),
      fb303::COUNT);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.num_{}_timeout",
          Constants::kTypeFinalizedFullSync.toString()),
      fb303::COUNT);

  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.{}_duration_ms", Constants::kTypeFullSync.toString()),
      fb303::AVG);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.{}_duration_ms", Constants::kTypeFloodPub.toString()),
      fb303::AVG);
  fb303::fbData->addStatExportType(
      fmt::format(
          "kvstore.thrift.{}_duration_ms",
          Constants::kTypeFinalizedFullSync.toString()),
      fb303::AVG);

  fb303::fbData->addStatExportType(
      "kvstore.thrift.num_missing_keys", fb303::SUM);
  fb303::fbData->addStatExportType(
      "kvstore.thrift.num_flood_key_vals", fb303::SUM);
  fb303::fbData->addStatExportType(
      "kvstore.thrift.num_keyvals_update", fb303::SUM);

  /*
   * Node-level (untagged) flood backpressure stats; see
   * kFloodBackpressureStats for the names, their export types, and why they
   * are registered rather than left to appear on first update. Each KvStoreDb
   * registers the area-tagged copies from the same table.
   *
   * Semantics worth knowing when reading them: backpressure_engaged /
   * backpressure_resolved are a matched pair, one increment per episode
   * (pendingFloodKeys_ going empty -> non-empty and back), so a persistent gap
   * means an episode never ended. The AVG-exported gauges carry steady-state
   * shape only -- an episode is usually shorter than one ODS sampling interval,
   * so peaks live in the sticky watermarks in KvStoreUtil instead.
   */
  for (const auto& [name, exportType] : kFloodBackpressureStats) {
    fb303::fbData->addStatExportType(std::string(name), exportType);
  }

  // Initialize stats keys
  fb303::fbData->addStatExportType("kvstore.expired_key_vals", fb303::SUM);
  fb303::fbData->addStatExportType("kvstore.rate_limit_keys", fb303::AVG);
  fb303::fbData->addStatExportType("kvstore.rate_limit_suppress", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.looped_publications", fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.received_redundant_publications", fb303::COUNT);

  /*
   * [KvStore Monitoring]
   */

  // Cmd statistics monitoring
  fb303::fbData->addStatExportType("kvstore.cmd_hash_dump", fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.cmd_self_originated_key_dump", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.cmd_key_dump", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.cmd_key_get", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.cmd_key_set", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.cmd_peer_add", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.cmd_peer_dump", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.cmd_per_del", fb303::COUNT);

  // KvStore publications monitoring
  fb303::fbData->addStatExportType(
      "kvstore.received_publications", fb303::COUNT);
  fb303::fbData->addStatExportType("kvstore.received_key_vals", fb303::SUM);
  fb303::fbData->addStatExportType("kvstore.updated_key_vals", fb303::SUM);
  fb303::fbData->addStatExportType(
      "kvstore.num_conflict_version_key", fb303::SUM);
  fb303::fbData->addStatExportType("kvstore.last_update", fb303::AVG);
}

// static util function to fetch peers by state
template <class ClientType>
std::vector<std::string>
KvStoreDb<ClientType>::getPeersByState(thrift::KvStorePeerState state) {
  std::vector<std::string> res;
  for (auto const& [_, peer] : thriftPeers_) {
    if (*peer.peerSpec.state() == state) {
      res.emplace_back(peer.nodeName);
    }
  }
  return res;
}

/*
 * A util wrapper function which calls both logStateTransition and
 * publishPeerStateCounters functions
 */
template <class ClientType>
void
KvStoreDb<ClientType>::logStateTransitionWithCounterPublication(
    std::string const& peerName,
    thrift::KvStorePeerState oldState,
    thrift::KvStorePeerState newState) {
  logStateTransition(peerName, oldState, newState);
  publishPeerStateCounters();
}

// static util function to log state transition
template <class ClientType>
void
KvStoreDb<ClientType>::logStateTransition(
    std::string const& peerName,
    thrift::KvStorePeerState oldState,
    thrift::KvStorePeerState newState) {
  SYSLOG(INFO)
      << EventTag() << AreaTag()
      << fmt::format(
             "State change: [{}] -> [{}] for peer: {}",
             apache::thrift::util::enumNameSafe<thrift::KvStorePeerState>(
                 oldState),
             apache::thrift::util::enumNameSafe<thrift::KvStorePeerState>(
                 newState),
             peerName);
}

// a util function to publish number of peers by state as fb303 counters
template <class ClientType>
void
KvStoreDb<ClientType>::publishPeerStateCounters() {
  std::string areaType = getAreaTypeByAreaName(area_);

  uint32_t numIdlePeers =
      getPeersByState(thrift::KvStorePeerState::IDLE).size();
  uint32_t numSyncingPeers =
      getPeersByState(thrift::KvStorePeerState::SYNCING).size();
  uint32_t numInitializedPeers =
      getPeersByState(thrift::KvStorePeerState::INITIALIZED).size();
  fb303::fbData->setCounter(
      fmt::format(
          Constants::kKvStoreNumPeerByStateCounter,
          areaType,
          apache::thrift::util::enumNameSafe(thrift::KvStorePeerState::IDLE)),
      numIdlePeers);
  fb303::fbData->setCounter(
      fmt::format(
          Constants::kKvStoreNumPeerByStateCounter,
          areaType,
          apache::thrift::util::enumNameSafe(
              thrift::KvStorePeerState::SYNCING)),
      numSyncingPeers);
  fb303::fbData->setCounter(
      fmt::format(
          Constants::kKvStoreNumPeerByStateCounter,
          areaType,
          apache::thrift::util::enumNameSafe(
              thrift::KvStorePeerState::INITIALIZED)),
      numInitializedPeers);

  // Publish counters for setting up Alerts monitoring
  if ((numIdlePeers + numSyncingPeers > 0) && (numInitializedPeers == 0)) {
    fb303::fbData->setCounter(
        fmt::format(Constants::kKvStoreAllPeerNotInitialized, areaType), 1);
  } else {
    fb303::fbData->setCounter(
        fmt::format(Constants::kKvStoreAllPeerNotInitialized, areaType), 0);
  }
}

// static util function to fetch current peer state
template <class ClientType>
std::optional<thrift::KvStorePeerState>
KvStoreDb<ClientType>::getCurrentState(std::string const& peerName) {
  auto thriftPeerIt = thriftPeers_.find(peerName);
  if (thriftPeerIt != thriftPeers_.end()) {
    return *thriftPeerIt->second.peerSpec.state();
  }
  return std::nullopt;
}

/**
 * @brief static util function to get epoch time
 *
 * @return int64_t  elapsed time in ms
 */
inline int64_t
getTimeSinceEpochMs(void) {
  auto curTime = std::chrono::steady_clock::now();
  return (std::chrono::duration_cast<std::chrono::milliseconds>(
              curTime.time_since_epoch())
              .count());
}

/**
 * @brief static util function to fetch current peer state epoch time
 *
 * @param peerName  name of the kvstore peer
 *
 * @return int64_t  epoch time in ms
 */
template <class ClientType>
int64_t
KvStoreDb<ClientType>::getCurrentStateEpochTimeMs(std::string const& peerName) {
  auto thriftPeerIt = thriftPeers_.find(peerName);
  if (thriftPeerIt != thriftPeers_.end()) {
    return *thriftPeerIt->second.peerSpec.stateEpochTimeMs();
  }
  return 0;
}

/**
 * @brief static util function to fetch peer flaps
 *
 * @param peerName  name of the kvstore peer
 *
 * @return <int32_t>  number of flaps
 */
template <class ClientType>
int32_t
KvStoreDb<ClientType>::getCurrentFlaps(std::string const& peerName) {
  auto thriftPeerIt = thriftPeers_.find(peerName);
  if (thriftPeerIt != thriftPeers_.end()) {
    return *thriftPeerIt->second.peerSpec.flaps();
  }
  return 0;
}

// static util function for state transition
template <class ClientType>
thrift::KvStorePeerState
KvStoreDb<ClientType>::getNextState(
    std::optional<thrift::KvStorePeerState> const& currState,
    KvStorePeerEvent const& event) {
  /*
   *
   * This is the state transition matrix for KvStorePeerState. It is a
   * sparse-matrix with row representing `KvStorePeerState` and column
   * representing `KvStorePeerEvent`. State transition is driven by
   * certain event. Invalid state jump will cause fatal error.
   *
   */
  static const std::vector<std::vector<std::optional<thrift::KvStorePeerState>>>
      stateMap = {
          /*
           * index 0 - IDLE
           * PEER_ADD => SYNCING
           * THRIFT_API_ERROR => IDLE
           * INCONSISTENCY_DETECTED => IDLE
           */
          {thrift::KvStorePeerState::SYNCING,
           std::nullopt,
           std::nullopt,
           thrift::KvStorePeerState::IDLE,
           thrift::KvStorePeerState::IDLE},
          /*
           * index 1 - SYNCING
           * SYNC_RESP_RCVD => INITIALIZED
           * THRIFT_API_ERROR => IDLE
           * INCONSISTENCY_DETECTED => IDLE
           */
          {std::nullopt,
           std::nullopt,
           thrift::KvStorePeerState::INITIALIZED,
           thrift::KvStorePeerState::IDLE,
           thrift::KvStorePeerState::IDLE},
          /*
           * index 2 - INITIALIZED
           * SYNC_RESP_RCVD => INITIALIZED
           * THRIFT_API_ERROR => IDLE
           * INCONSISTENCY_DETECTED => IDLE
           */
          {std::nullopt,
           std::nullopt,
           thrift::KvStorePeerState::INITIALIZED,
           thrift::KvStorePeerState::IDLE,
           thrift::KvStorePeerState::IDLE}};

  CHECK(currState.has_value()) << "Current state is 'UNDEFINED'";

  std::optional<thrift::KvStorePeerState> nextState =
      stateMap[static_cast<uint32_t>(currState.value())]
              [static_cast<uint32_t>(event)];

  CHECK(nextState.has_value()) << "Next state is 'UNDEFINED'";

  return nextState.value();
}

/*
 *
 * KvStorePeer is the struct representing peer information including:
 *  - thrift client;
 *  - peerSpec;
 *  - backoff;
 *  - etc.
 *
 */
template <class ClientType>
KvStoreDb<ClientType>::KvStorePeer::KvStorePeer(
    const std::string& nodeName,
    const std::string& areaTag,
    const thrift::PeerSpec& ps,
    const ExponentialBackoff<std::chrono::milliseconds>& expBackoff,
    const KvStoreParams& kvParams)
    : nodeName(nodeName),
      areaTag(areaTag),
      peerSpec(ps),
      expBackoff(expBackoff),
      kvParams_(kvParams) {
  peerSpec.state() = thrift::KvStorePeerState::IDLE;
  CHECK(!this->nodeName.empty());
  CHECK(!this->areaTag.empty());
  CHECK(!this->peerSpec.peerAddr()->empty());
  CHECK(
      this->expBackoff.getInitialBackoff() <= this->expBackoff.getMaxBackoff());
  XLOGF(
      INFO,
      "node: {}, initial backoff {} and max backoff {}",
      nodeName,
      this->expBackoff.getInitialBackoff().count(),
      this->expBackoff.getMaxBackoff().count());
}

template <class ClientType>
template <typename Fn>
auto
KvStoreDb<ClientType>::KvStorePeer::withSecureFallback(
    const char* callerName, const std::string& counterName, Fn&& fn)
    -> std::invoke_result_t<Fn, ClientType*> {
  if (!kvParams_.enable_secure_thrift_client) {
    return fn(plainTextClient.get());
  }
  try {
    return fn(secureClient.get());
  } catch (const folly::AsyncSocketException& ex) {
    XLOGF(ERR, "{} got exception: {}", callerName, ex.what());
    fb303::fbData->addStatValue(counterName, 1, fb303::COUNT);
    return fn(plainTextClient.get());
  }
}

template <class ClientType>
folly::SemiFuture<folly::Unit>
KvStoreDb<ClientType>::KvStorePeer::setKvStoreKeyValsWrapper(
    const std::string& area, const thrift::KeySetParams& keySetParams) {
  return withSecureFallback(
      __FUNCTION__,
      "kvstore.thrift.semifuture_setKvStoreKeyVals.secure_client.failure",
      [&](ClientType* client) {
        return client->semifuture_setKvStoreKeyVals(keySetParams, area);
      });
}

template <class ClientType>
folly::SemiFuture<folly::Unit>
KvStoreDb<ClientType>::KvStorePeer::sendPreSerializedSetKvStoreKeyVals(
    const folly::IOBuf& serializedBuf,
    uint16_t protocolId,
    bool preCompressed) {
  auto sendVia = [&](ClientType* client) -> folly::SemiFuture<folly::Unit> {
    if (!client || !client->getChannel()) {
      return folly::makeSemiFuture<folly::Unit>(
          folly::make_exception_wrapper<std::runtime_error>(
              "client or channel is null"));
    }
    auto [promise, future] = folly::makePromiseContract<folly::Unit>();
    auto* channel = client->getChannel();

    auto header = std::make_shared<apache::thrift::transport::THeader>();
    header->setProtocolId(protocolId);

    if (preCompressed) {
      header->setPreCompressedAlgorithm(
          apache::thrift::CompressionAlgorithm::ZSTD);
    }

    // Static method metadata — allocated once, never freed (intentional).
    static auto* methodData /* library-local */ =
        new apache::thrift::MethodMetadata::Data(
            "setKvStoreKeyVals",
            apache::thrift::FunctionQualifier::Unspecified,
            "KvStoreService");

    channel->sendRequestResponse(
        apache::thrift::RpcOptions{},
        apache::thrift::MethodMetadata::from_static(methodData),
        apache::thrift::SerializedRequest(serializedBuf.clone()),
        std::move(header),
        apache::thrift::RequestClientCallback::Ptr(
            new detail::FloodResponseCallback(std::move(promise))),
        nullptr);

    return std::move(future);
  };

  return withSecureFallback(
      __FUNCTION__,
      "kvstore.thrift.semifuture_setKvStoreKeyVals.secure_client.failure",
      sendVia);
}

template <class ClientType>
folly::SemiFuture<thrift::Publication>
KvStoreDb<ClientType>::KvStorePeer::getKvStoreKeyValsFilteredAreaWrapper(
    const thrift::KeyDumpParams& filter, const std::string& area) {
  return withSecureFallback(
      __FUNCTION__,
      "kvstore.thrift.semifuture_getKvStoreKeyValsFilteredArea.secure_client.failure",
      [&](ClientType* client) {
        return client->semifuture_getKvStoreKeyValsFilteredArea(filter, area);
      });
}

template <class ClientType>
bool
KvStoreDb<ClientType>::KvStorePeer::getOrCreateThriftClient(
    OpenrEventBase* evb, std::optional<int> maybeIpTos) {
  // use the existing thrift client if any
  if (kvParams_.enable_secure_thrift_client) {
    if (secureClient && plainTextClient) {
      return true;
    }
  } else {
    if (plainTextClient) {
      return true;
    }
  }

  try {
    XLOGF(
        INFO,
        "{} [Thrift Sync] Creating thrift client with addr: {}, port: {}, peerName: {}",
        areaTag,
        *peerSpec.peerAddr(),
        *peerSpec.ctrlPort(),
        nodeName);

    if (kvParams_.enable_secure_thrift_client) {
      auto context = std::make_shared<folly::SSLContext>();
      context->setVerificationOption(
          folly::SSLContext::VerifyServerCertificate::IF_PRESENTED);
      context->loadTrustedCertificates(kvParams_.x509_ca_path->c_str());
      // Thrift's Rocket transport requires an ALPN
      context->setAdvertisedNextProtocols({"rs"});
      context->loadCertificate(kvParams_.x509_cert_path->c_str());
      context->loadPrivateKey(kvParams_.x509_key_path->c_str());
      folly::ssl::SSLCommonOptions::setClientOptions(*context);
      /*
       * Since we are suggesting support for rocket in ALPN,
       * we should use RocketClientChannel to match what is negotiated
       */
      secureClient = getOpenrCtrlSecureClient<ClientType>(
          *(evb->getEvb()),
          context,
          folly::IPAddress(*peerSpec.peerAddr()), /* v6LinkLocal */
          *peerSpec.ctrlPort(), /* port to establish TCP connection */
          Constants::kServiceConnSSLTimeout, /* client connection timeout */
          Constants::kServiceProcTimeout, /* request processing timeout */
          folly::AsyncSocket::anyAddress(), /* bindAddress */
          maybeIpTos, /* IP_TOS value for control plane */
          true /* enable socket keepalive */);
      fb303::fbData->addStatValue(
          "kvstore.thrift.secure_client", 1, fb303::COUNT);
    }
    plainTextClient = getOpenrCtrlPlainTextClient<ClientType>(
        *(evb->getEvb()),
        folly::IPAddress(*peerSpec.peerAddr()), /* v6LinkLocal */
        *peerSpec.ctrlPort(), /* port to establish TCP connection */
        Constants::kServiceConnTimeout, /* client connection timeout */
        Constants::kServiceProcTimeout, /* request processing timeout */
        folly::AsyncSocket::anyAddress(), /* bindAddress */
        maybeIpTos /* IP_TOS value for control plane */,
        true /* enable socket keepalive */);

    fb303::fbData->addStatValue(
        "kvstore.thrift.plaintext_client", 1, fb303::COUNT);
  } catch (std::exception const& e) {
    XLOGF(
        ERR,
        "{} [Thrift Sync] Failed creating thrift client with addr: {}, port: {}, peerName: {}. Exception: {}",
        areaTag,
        *peerSpec.peerAddr(),
        *peerSpec.ctrlPort(),
        nodeName,
        folly::exceptionStr(e));

    // record telemetry for thrift calls
    fb303::fbData->addStatValue(
        "kvstore.thrift.num_client_connection_failure", 1, fb303::COUNT);

    // clean up state for next round of scanning
    plainTextClient.reset();
    secureClient.reset();
    expBackoff.reportError(); // apply exponential backoff
    return false;
  }
  return true;
}

/*
 * KvStoreDb is the class instance that maintains the KV pairs with internal
 * map per AREA. KvStoreDb will sync with peers to maintain eventual
 * consistency. It supports external message exchanging through Thrift
 * channel.
 *
 * NOTE Monitoring:
 * This module exposes fb303 counters that can be leveraged for monitoring
 * KvStoreDb's correctness and performance behevior in production
 *
 * kvstore.thrift.secure_client: # of secure client creation;
 * kvstore.thrift.plaintext_client: # of plaintext client creation;
 * kvstore.thrift.num_client_connection_failure: # of client creation
 * failures;
 *
 * kvstore.thrift.num_full_sync: # of full-sync performed;
 * kvstore.thrift.num_missing_keys: # of missing keys from syncing with peer;
 * kvstore.thrift.num_full_sync_success: # of successful full-sync performed;
 * kvstore.thrift.num_full_sync_failure: # of failed full-sync performed;
 * kvstore.thrift.num_full_sync_timeout: # of full-sync reqs that timed out
 * waiting for the peer (no reply within kServiceProcTimeout);
 * kvstore.thrift.full_sync_duration_ms: avg time elapsed for a full-sync req;
 *
 * kvstore.thrift.num_flood_pub: # of flooding req issued;
 * kvstore.thrift.num_flood_key_vals: # of keyVals one flooding req contains;
 * kvstore.thrift.num_flood_pub_success: # of successful flooding req
 * performed;
 *
 * kvstore.thrift.num_flood_pub_failure: # of failed flooding req
 * performed;
 * kvstore.thrift.num_flood_pub_timeout: # of flooding reqs that timed out
 * waiting for the peer;
 *
 * kvstore.thrift.flood_pub_duration_ms: avg time elapsed for a
 * flooding req;
 *
 * kvstore.thrift.num_finalized_sync: # of finalized finalized-sync performed;
 * kvstore.thrift.num_finalized_sync_success: # of successful finalized-sync;
 * kvstore.thrift.num_finalized_sync_failure: # of failed finalized-sync;
 * kvstore.thrift.num_finalized_sync_timeout: # of finalized-sync reqs that
 * timed out waiting for the peer;
 * kvstore.thrift.finalized_sync_duration_ms: avg time elapsed for a req;
 */
template <class ClientType>
KvStoreDb<ClientType>::KvStoreDb(
    OpenrEventBase* evb,
    KvStoreParams& kvParams,
    const std::string& area,
    const std::string& nodeId,
    std::function<void()> initialKvStoreSyncedCallback,
    std::function<void()> initialSelfOriginatedKeysSyncedCallback)
    : kvParams_(kvParams),
      area_(area),
      areaTag_(fmt::format("[Area {}] ", area)),
      initialKvStoreSyncedCallback_(initialKvStoreSyncedCallback),
      initialSelfOriginatedKeysSyncedCallback_(
          initialSelfOriginatedKeysSyncedCallback),
      evb_(evb) {
  floodCallbackState_ = std::make_shared<FloodCallbackState>();

  if (kvParams_.floodRate) {
    floodLimiter_ = std::make_unique<folly::BasicTokenBucket<>>(
        *kvParams_.floodRate->flood_msg_per_sec(),
        *kvParams_.floodRate->flood_msg_burst_size());
    pendingPublicationTimer_ =
        folly::AsyncTimeout::make(*evb_->getEvb(), [this]() noexcept {
          if (!floodLimiter_->consume(1)) {
            pendingPublicationTimer_->scheduleTimeout(
                Constants::kFloodPendingPublication);
            return;
          }
          floodBufferedUpdates();
        });
  }

  /*
   * [Incremental flooding]
   *
   * Backstop for the flood memory budget, kept separate from
   * pendingPublicationTimer_ on purpose: the two want opposite timer
   * semantics. The rate limiter wants debounce (every buffered publication
   * pushes the flush out, coalescing a burst), whereas this one wants a
   * deadline -- re-arming it on every deferral would push the tick out
   * indefinitely under sustained backpressure, which is precisely the case it
   * exists to recover from. Sharing one AsyncTimeout would force one of the
   * two to take the other's semantics.
   *
   * Normally an in-flight flood RPC's completion drains pendingFloodKeys_ and
   * this never fires; it is here for the quiescent wedge, where a completion
   * was lost and no further publication arrives to re-drive the drain.
   */
  if (kvParams_.enable_flood_pub_pre_compression) {
    floodDrainTimer_ =
        folly::AsyncTimeout::make(*evb_->getEvb(), [this]() noexcept {
          reconcileAndDrainPendingFloods();
          if (!pendingFloodKeys_.empty()) {
            armFloodDrainTimer();
          }
        });
  }

  XLOGF(
      INFO, "{} Starting kvstore DB instance for node: {}", AreaTag(), nodeId);

  {
    // Create a fiber task to periodically dump flooding topology.
    auto fiber = evb_->addFiberTaskFuture([this]() mutable noexcept {
      XLOGF(DBG1, "{}Starting flood-topo dump task", AreaTag());
      floodTopoDumpTask();
      XLOGF(DBG1, "[Exit] {} Flood-topo dump task finished.", AreaTag());
    });
    kvStoreDbWorkers_.emplace_back(std::move(fiber));
  }

  {
    // Create a fiber task to periodically check adj key ttl.
    auto fiber = evb_->addFiberTaskFuture([this]() mutable noexcept {
      XLOGF(DBG1, "{}Starting ttl-check task", AreaTag());
      checkKeyTtlTask();
      XLOGF(DBG1, "[Exit] {} Ttl-check task finished.", AreaTag());
    });
    kvStoreDbWorkers_.emplace_back(std::move(fiber));
  }

  // Perform full-sync if there are peers to sync with.
  thriftSyncTimer_ = folly::AsyncTimeout::make(
      *evb_->getEvb(), [this]() noexcept { requestThriftPeerSync(); });

  /*
   * Hook up timer with cleanupTtlCountdownQueue(). The actual scheduling
   * happens within updateTtlCountdownQueue()
   */
  ttlCountdownTimer_ = folly::AsyncTimeout::make(
      *evb_->getEvb(), [this]() noexcept { cleanupTtlCountdownQueue(); });

  // Create ttl timer for refreshing ttls of self-originated key-vals
  selfOriginatedKeyTtlTimer_ = folly::AsyncTimeout::make(
      *evb_->getEvb(), [this]() noexcept { advertiseTtlUpdates(); });

  // Create timer to advertise pending key-vals
  advertiseKeyValsTimer_ =
      folly::AsyncTimeout::make(*evb_->getEvb(), [this]() noexcept {
        // Advertise all pending keys
        advertiseSelfOriginatedKeys();

        // Clear all backoff if they are passed away
        for (auto& [key, selfOriginatedVal] : selfOriginatedKeyVals_) {
          auto& backoff = selfOriginatedVal.keyBackoff;
          if (backoff.has_value() && backoff.value().canTryNow()) {
            XLOGF(DBG2, "Clearing off the exponential backoff for key {}", key);
            backoff.value().reportSuccess();
          }
        }
      });

  // create throttled fashion of ttl update
  selfOriginatedTtlUpdatesThrottled_ = std::make_unique<AsyncThrottle>(
      evb_->getEvb(),
      Constants::kKvStoreSyncThrottleTimeout,
      [this]() noexcept { advertiseTtlUpdates(); });

  // create throttled fashion of advertising pending keys
  advertiseSelfOriginatedKeysThrottled_ = std::make_unique<AsyncThrottle>(
      evb_->getEvb(),
      Constants::kKvStoreSyncThrottleTimeout,
      [this]() noexcept { advertiseSelfOriginatedKeys(); });

  // create throttled fashion of unsetting pending keys
  unsetSelfOriginatedKeysThrottled_ = std::make_unique<AsyncThrottle>(
      evb_->getEvb(),
      Constants::kKvStoreClearThrottleTimeout,
      [this]() noexcept { unsetPendingSelfOriginatedKeys(); });

  // initialize KvStore per-area counters
  fb303::fbData->addStatExportType(
      "kvstore.updated_key_vals." + area, fb303::SUM);
  fb303::fbData->addStatExportType(
      "kvstore.received_key_vals." + area, fb303::SUM);
  fb303::fbData->addStatExportType(
      "kvstore.received_publications." + area, fb303::COUNT);
  fb303::fbData->addStatExportType(
      "kvstore.num_expiring_keys." + area, fb303::SUM);
  fb303::fbData->addStatExportType(
      "kvstore.num_flood_peers." + area, fb303::SUM);

  /*
   * Area-tagged copies of the flood backpressure stats (the untagged versions
   * are registered in KvStore::initGlobalCounters). The flood memory budget is
   * per area, so a global-only counter cannot say which area is under pressure
   * on a multi-area node.
   */
  for (const auto& [name, exportType] : kFloodBackpressureStats) {
    fb303::fbData->addStatExportType(
        fmt::format("{}.{}", name, area), exportType);
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::stop() {
  XLOGF(DBG1, "[Exit] Mark kvStoreDb with area {} stopped", AreaTag());

  // Mark this kvStoreDb stopped to no longer processing data
  isStopped_ = true;

  // Send stop signal for internal fibers
  floodTopoStopSignal_.post();
  ttlCheckStopSignal_.post();

  // waits for all child fibers to complete
  folly::collectAll(kvStoreDbWorkers_.begin(), kvStoreDbWorkers_.end()).get();

  // NOTE: folly::AsyncTimeout and AsyncThrottle must be tear-down in evb loop
  evb_->getEvb()->runImmediatelyOrRunInEventBaseThreadAndWait([this]() {
    /*
     * Detach in-flight flood continuations before destroying clients, so a late
     * completion neither dereferences this KvStoreDb nor credits a budget that
     * is about to go away. Shutdown and test-teardown only; see
     * FloodCallbackState for why this is safe to read relaxed.
     */
    floodCallbackState_->alive.store(false, std::memory_order_relaxed);

    // Reverse order to reset throttle
    unsetSelfOriginatedKeysThrottled_.reset();
    advertiseSelfOriginatedKeysThrottled_.reset();
    selfOriginatedTtlUpdatesThrottled_.reset();

    // Reverse order to reset timer
    advertiseKeyValsTimer_.reset();
    selfOriginatedKeyTtlTimer_.reset();
    ttlCountdownTimer_.reset();
    thriftSyncTimer_.reset();

    /*
     * Deliberately unguarded: these two timers are created under different
     * config knobs, and a teardown guard that has to mirror a creation
     * condition is one edit away from leaking a live AsyncTimeout into the
     * evb.
     */
    pendingPublicationTimer_.reset();
    floodDrainTimer_.reset();

    // Clean up peer with client connection
    thriftPeers_.clear();
  });

  XLOGF(INFO, "[Exit] {} Successfully stopped KvStoreDb.", AreaTag());
}

template <class ClientType>
void
KvStoreDb<ClientType>::floodTopoDumpTask() noexcept {
  while (true) { // Break when stop signal is ready
    /*
     * Sleep before next check
     * ATTN: sleep first to avoid empty peers when KvStoreDb initially starts.
     */
    if (floodTopoStopSignal_.try_wait_for(Constants::kFloodTopoDumpInterval)) {
      break; // Baton was posted
    } else {
      floodTopoStopSignal_.reset(); // Baton experienced timeout
    }
    floodTopoDump();
  } // while
}

template <class ClientType>
void
KvStoreDb<ClientType>::floodTopoDump() noexcept {
  const auto& floodPeers = getFloodPeers();

  XLOGF(
      INFO,
      "{}[Flood Topo] NodeId: {}, flooding peers: [{}]",
      AreaTag(),
      kvParams_.nodeId,
      folly::join(",", floodPeers));

  // Expose number of flood peers into ODS counter
  fb303::fbData->addStatValue(
      "kvstore.num_flood_peers." + area_, floodPeers.size(), fb303::SUM);
}

template <class ClientType>
void
KvStoreDb<ClientType>::checkKeyTtlTask() noexcept {
  while (true) { // Break when stop signal is ready
    /*
     * Sleep before next check
     * ATTN: sleep first to avoid empty peers when KvStoreDb initially starts.
     */
    if (ttlCheckStopSignal_.try_wait_for(Constants::kFloodTopoDumpInterval)) {
      break; // Baton was posted
    } else {
      ttlCheckStopSignal_.reset(); // Baton experienced timeout
    }
    checkKeyTtl();
  } // while
}

template <class ClientType>
void
KvStoreDb<ClientType>::checkKeyTtl() noexcept {
  // total number of unexpected keys below ttl alert threshold
  auto cnt{0};

  KvStoreFilters filter{
      {Constants::kAdjDbMarker.toString()}, /* match "adj:" key only */
      {}, /* originator match */
      thrift::FilterOperator::OR /* matching type */};

  for (auto const& [k, v] : kvStore_) {
    if (!filter.keyMatch(k, v)) {
      continue;
    }
    /*
     * ATTN: ttl is refreshed every keyTtl.count() / 4 by default.
     * Increment the counter if the following condition fulfilled:
     *
     * 1. If keyTtl.count() is below the threshold of 1/2 keyTtl, this
     * indicates that the ttl-refreshing sent from peer on timstamp of
     * {3/4, 1/2} keyTtl are NOT received;
     *
     * 2. If the originator of this adj key is still connected to KvStore,
     * this is a strong signal that flooding topo is in bad state;
     */
    if (*v.ttl() < kvParams_.keyTtl.count() / 2 and
        thriftPeers_.count(*v.originatorId())) {
      XLOGF(ERR, "Ttl of {} drops below 50% threshold and going to expire", k);
      cnt += 1;
    }
  }

  // Expose number of about-to-expire adj keys into ODS counter
  fb303::fbData->addStatValue(
      "kvstore.num_expiring_keys." + area_, cnt, fb303::SUM);
}

template <class ClientType>
void
KvStoreDb<ClientType>::setSelfOriginatedKey(
    std::string const& key, std::string const& value, uint32_t version) {
  XLOGF(DBG3, "{}{} called for key: {}", AreaTag(), __FUNCTION__, key);

  // Create 'thrift::Value' object which will be sent to KvStore
  thrift::Value thriftValue = createThriftValue(
      version,
      kvParams_.nodeId,
      value,
      kvParams_.keyTtl.count(),
      0 /* ttl version */,
      0 /* hash */);
  CHECK(thriftValue.value());

  // Use one version number higher than currently in KvStore if not specified
  if (!version) {
    auto it = kvStore_.find(key);
    if (it != kvStore_.end()) {
      thriftValue.version() = *it->second.version() + 1;
    } else {
      thriftValue.version() = 1;
    }
  }

  /*
   * Store self-originated key-vals in cache
   * ATTN: ttl backoff will be set separately in scheduleTtlUpdates()
   */
  auto selfOriginatedVal = SelfOriginatedValue(thriftValue);
  selfOriginatedKeyVals_[key] = std::move(selfOriginatedVal);

  // Advertise key to KvStore
  thrift::KeyVals keyVals = {{key, thriftValue}};
  thrift::KeySetParams params;
  params.keyVals() = std::move(keyVals);
  setKeyVals(std::move(params), true /* self-originated update */);

  // Add ttl backoff and trigger selfOriginatedKeyTtlTimer_
  scheduleTtlUpdates(key, false /* advertiseImmediately */);
}

template <class ClientType>
void
KvStoreDb<ClientType>::persistSelfOriginatedKey(
    std::string const& key, std::string const& value) {
  XLOGF(DBG3, "{}{} called for key: {}", AreaTag(), __FUNCTION__, key);

  // Look key up in local cached storage
  auto selfOriginatedKeyIt = selfOriginatedKeyVals_.find(key);

  /*
   * Advertise key-val if old key-val needs to be overridden or key does not
   * exist in KvStore already.
   */
  bool shouldAdvertise = false;

  /*
   * Create the default thrift value with:
   *  1. version - [NOT FILLED] - 0 is INVALID
   *  2. originatorId - [DONE] - nodeId
   *  3. value - [DONE] - value
   *  4. ttl - [DONE] - kvParams_.keyTtl.count()
   *  5. ttlVersion - [NOT FILLED] - empty
   *  6. hash - [OPTIONAL] - empty
   */
  thrift::Value thriftValue =
      createThriftValue(0, kvParams_.nodeId, value, kvParams_.keyTtl.count());
  CHECK(thriftValue.value());

  /*
   * Two cases for this particular (k, v) pair:
   *  1) Key is first-time persisted:
   *     Retrieve it from `kvStore_`.
   *      <1> Key is NOT found in `KvStore` (ATTN:
   *          new key advertisement)
   *      <2> Key is found in `KvStore`. Override the
   *          value with authoritative operation.
   *  2) Key has been persisted before:
   *     Retrieve it from cached self-originated key-vals;
   */
  if (selfOriginatedKeyIt == selfOriginatedKeyVals_.end()) {
    // Key is first-time persisted. Check if key is in KvStore.
    auto keyIt = kvStore_.find(key);
    if (keyIt == kvStore_.end()) {
      // Key is not in KvStore. Set initial version and ready to advertise.
      thriftValue.version() = 1;
      shouldAdvertise = true;
    } else {
      /*
       * Key is NOT persisted but can be found inside KvStore.
       * This can be keys advertised by our previous incarnation.
       */
      thriftValue = keyIt->second;
      // TTL update pub is never saved in kvstore. Value is not std::nullopt.
      DCHECK(thriftValue.value());
    }
  } else {
    // Key has been persisted before
    thriftValue = selfOriginatedKeyIt->second.value;
    if (*thriftValue.value() == value) {
      // this is a no op, return early and change no state
      return;
    }
  }

  /*
   * Override thrift::Value if
   *  1) the SAME key is originated by different node;
   *  2) the peristed value has changed;
   */
  if (*thriftValue.originatorId() != kvParams_.nodeId or
      *thriftValue.value() != value) {
    (*thriftValue.version())++;
    thriftValue.ttlVersion() = 0;
    thriftValue.value() = value;
    thriftValue.originatorId() = kvParams_.nodeId;
    shouldAdvertise = true;
  }

  /*
   * Override ttl value to new one.
   * ATTN: When ttl changes but value doesn't, we should advertise ttl
   * immediately so that new ttl is in effect.
   */
  const bool hasTtlChanged =
      (kvParams_.keyTtl.count() != *thriftValue.ttl()) ? true : false;
  thriftValue.ttl() = kvParams_.keyTtl.count();

  // Cache it in selfOriginatedKeyVals. Override the existing one.
  if (selfOriginatedKeyIt == selfOriginatedKeyVals_.end()) {
    auto selfOriginatedVal = SelfOriginatedValue(std::move(thriftValue));
    selfOriginatedKeyVals_.emplace(key, std::move(selfOriginatedVal));
  } else {
    selfOriginatedKeyIt->second.value = std::move(thriftValue);
  }

  // Override existing backoff as well
  selfOriginatedKeyVals_[key].keyBackoff =
      ExponentialBackoff<std::chrono::milliseconds>(
          Constants::kInitialBackoff, Constants::kMaxBackoff);

  // Add keys to list of pending keys
  if (shouldAdvertise) {
    keysToAdvertise_.insert(key);
  }

  // Throttled advertisement of pending keys
  advertiseSelfOriginatedKeysThrottled_->operator()();

  // Add ttl backoff and trigger selfOriginatedKeyTtlTimer_
  scheduleTtlUpdates(key, hasTtlChanged /* advertiseImmediately */);
}

template <class ClientType>
void
KvStoreDb<ClientType>::advertiseSelfOriginatedKeys() {
  XLOGF(
      DBG3,
      "Advertising Self Originated Keys. Num keys to advertise: {}",
      keysToAdvertise_.size());

  // advertise pending key for each area
  if (keysToAdvertise_.empty()) {
    return;
  }

  // Build set of keys to advertise
  thrift::KeyVals keyVals{};
  // Build keys to be cleaned from local storage
  std::vector<std::string> keysToClear;

  std::chrono::milliseconds timeout = kvParams_.syncMaxBackoff;
  for (auto const& key : keysToAdvertise_) {
    /*
     * Each key was introduced through a persistSelfOriginatedKey() call.
     * Therefore, each key is in selfOriginatedKeyVals_ and has a keyBackoff.
     */
    auto& selfOriginatedValue = selfOriginatedKeyVals_.at(key);
    const auto& thriftValue = selfOriginatedValue.value;
    CHECK(selfOriginatedValue.keyBackoff.has_value());

    auto& backoff = selfOriginatedValue.keyBackoff.value();

    // Proceed only if key backoff is active
    if (!backoff.canTryNow()) {
      XLOGF(DBG2, "{}Skipping key: {}", AreaTag(), key);
      timeout = std::min(timeout, backoff.getTimeRemainingUntilRetry());
      continue;
    }

    // Apply backoff
    backoff.reportError();
    timeout = std::min(timeout, backoff.getTimeRemainingUntilRetry());

    detail::printKeyValInArea(
        "Advertising key update", AreaTag(), key, thriftValue);
    // Set in keyVals which is going to be advertise to the kvStore.
    DCHECK(thriftValue.value());
    keyVals.emplace(key, thriftValue);
    keysToClear.emplace_back(key);
  }

  // Advertise key-vals to KvStore
  thrift::KeySetParams params;
  params.keyVals() = std::move(keyVals);
  setKeyVals(std::move(params), true /* self-originated update */);

  if (!initialSelfOriginatedKeysSyncCompleted_) {
    initialSelfOriginatedKeysSyncCompleted_ = true;
    initialSelfOriginatedKeysSyncedCallback_();
  }

  // clear out variable used for batching advertisements
  for (auto const& key : keysToClear) {
    keysToAdvertise_.erase(key);
  }

  // Schedule next-timeout for processing/clearing backoffs
  XLOGF(DBG2, "Scheduling timer after {}ms.", timeout.count());
  advertiseKeyValsTimer_->scheduleTimeout(timeout);
}

template <class ClientType>
void
KvStoreDb<ClientType>::unsetSelfOriginatedKey(
    std::string const& key, std::string const& value) {
  XLOGF(DBG3, "{}{} called for key: {}", AreaTag(), __FUNCTION__, key);

  // erase key
  eraseSelfOriginatedKey(key);

  /*
   * Check if key is in KvStore. If key doesn't exist in KvStore no need to
   * add it as "empty". This condition should not exist.
   */
  auto keyIt = kvStore_.find(key);
  if (keyIt == kvStore_.end()) {
    return;
  }

  // Overwrite all values and increment version.
  auto thriftValue = keyIt->second;
  thriftValue.originatorId() = kvParams_.nodeId;
  (*thriftValue.version())++;
  thriftValue.ttlVersion() = 0;
  thriftValue.value() = value;

  keysToUnset_.emplace(key, std::move(thriftValue));
  // Send updates to KvStore via batch processing.
  unsetSelfOriginatedKeysThrottled_->operator()();
}

template <class ClientType>
void
KvStoreDb<ClientType>::eraseSelfOriginatedKey(std::string const& key) {
  XLOGF(DBG3, "{}{} called for key: {}", AreaTag(), __FUNCTION__, key);
  selfOriginatedKeyVals_.erase(key);
  keysToAdvertise_.erase(key);
}

template <class ClientType>
void
KvStoreDb<ClientType>::unsetPendingSelfOriginatedKeys() {
  if (keysToUnset_.empty()) {
    return;
  }

  // Build set of keys to update KvStore
  thrift::KeyVals keyVals;
  /*
   * Build keys to be cleaned from local storage. Do not remove from
   * keysToUnset_ directly while iterating.
   */
  std::vector<std::string> localKeysToUnset;

  for (auto const& [key, thriftVal] : keysToUnset_) {
    /*
     * ATTN: consider corner case of key X being:
     *  Case 1) first persisted then unset before throttling triggers
     *    X will NOT be persisted at all.
     *
     *  Case 2) first unset then persisted before throttling kicks in
     *    X will NOT be unset since it is inside `persistedKeyVals_`
     *
     *  Source of truth will be `persistedKeyVals_` as
     *  `unsetSelfOriginatedKey()` will do `eraseSelfOriginatedKey()`, which
     *  wipes out its existence.
     */
    auto it = selfOriginatedKeyVals_.find(key);
    if (it == selfOriginatedKeyVals_.end()) {
      // Case 1:  X is not persisted. Set new value.
      detail::printKeyValInArea("Unsetting", AreaTag(), key, thriftVal);
      keyVals.emplace(key, thriftVal);
      localKeysToUnset.emplace_back(key);
    } else {
      // Case 2: X is persisted. Do not set new value.
      localKeysToUnset.emplace_back(key);
    }
  }

  // Send updates to KvStore
  thrift::KeySetParams params;
  params.keyVals() = std::move(keyVals);
  setKeyVals(std::move(params), true /* self-originated update */);

  // Empty out keysToUnset_
  for (auto const& key : localKeysToUnset) {
    keysToUnset_.erase(key);
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::scheduleTtlUpdates(
    std::string const& key, bool advertiseImmediately) {
  int64_t ttl = kvParams_.keyTtl.count();

  auto& value = selfOriginatedKeyVals_.at(key);

  /*
   * renew before ttl expires. renew every ttl/4, i.e., try 3 times using
   * ExponetialBackoff to track remaining time before ttl expiration.
   */
  value.ttlBackoff = ExponentialBackoff<std::chrono::milliseconds>(
      std::chrono::milliseconds(ttl / 4),
      std::chrono::milliseconds(ttl / 4 + 1));

  /*
   * Delay first ttl advertisement by (ttl / 4). We have just advertised key
   * or update and would like to avoid sending unncessary immediate ttl update
   */
  if (!advertiseImmediately) {
    selfOriginatedKeyVals_[key].ttlBackoff.reportError();
  }

  // Trigger timer to advertise ttl updates for self-originated key-vals.
  selfOriginatedTtlUpdatesThrottled_->operator()();
}

template <class ClientType>
void
KvStoreDb<ClientType>::advertiseTtlUpdates() {
  // Build set of keys to advertise ttl updates
  auto timeout = Constants::kMaxTtlUpdateInterval;

  // all key-vals to advertise ttl updates for
  thrift::KeyVals keyVals;

  for (auto& [key, val] : selfOriginatedKeyVals_) {
    auto& thriftValue = val.value;
    auto& backoff = val.ttlBackoff;
    if (!backoff.canTryNow()) {
      XLOGF(DBG2, "{}Skipping key: {}", AreaTag(), key);

      timeout = std::min(timeout, backoff.getTimeRemainingUntilRetry());
      continue;
    }

    // Apply backoff
    backoff.reportError();
    timeout = std::min(timeout, backoff.getTimeRemainingUntilRetry());

    // Bump ttl version
    (*thriftValue.ttlVersion())++;

    /*
     * Create copy of thrift::Value without value field for bandwidth
     * efficiency when advertising
     */
    auto advertiseValue = createThriftValue(
        *thriftValue.version(),
        kvParams_.nodeId,
        std::nullopt, /* empty value */
        *thriftValue.ttl(), /* ttl */
        *thriftValue.ttlVersion()) /* ttl version */;

    // Set in keyVals which will be advertised to the kvStore
    DCHECK(!advertiseValue.value());
    detail::printKeyValInArea(
        "Advertising ttl update", AreaTag(), key, advertiseValue);
    keyVals.emplace(key, advertiseValue);
  }

  // Advertise to KvStore
  if (!keyVals.empty()) {
    thrift::KeySetParams params;
    params.keyVals() = std::move(keyVals);
    setKeyVals(std::move(params), true /* self-originated update */);
  }

  // Schedule next-timeout for processing/clearing backoffs
  XLOGF(DBG2, "{}Scheduling ttl timer after {}ms.", AreaTag(), timeout.count());

  selfOriginatedKeyTtlTimer_->scheduleTimeout(timeout);
}

template <class ClientType>
thrift::SetKeyValsResult
KvStoreDb<ClientType>::setKeyVals(
    thrift::KeySetParams&& setParams, bool isSelfOriginatedUpdate) {
  // Update statistics
  fb303::fbData->addStatValue("kvstore.cmd_key_set", 1, fb303::COUNT);

  // Update hash for key-values
  for (auto& [_, value] : *setParams.keyVals()) {
    if (value.value().has_value()) {
      value.hash() =
          generateHash(*value.version(), *value.originatorId(), value.value());
    }
  }

  // Create publication and merge it with local KvStore
  thrift::Publication rcvdPublication;
  rcvdPublication.keyVals() = std::move(*setParams.keyVals());
  rcvdPublication.nodeIds().move_from(setParams.nodeIds());
  auto pub = mergePublication(rcvdPublication, isSelfOriginatedUpdate);
  thrift::SetKeyValsResult result;
  result.noMergeReasons() = std::move(*pub.noMergeKeyVals());
  return result;
}

template <class ClientType>
void
KvStoreDb<ClientType>::updateTtlCountdownQueue(
    const thrift::Publication& publication, bool isSelfOriginatedUpdate) {
  for (const auto& [key, value] : *publication.keyVals()) {
    /*
     * self originated key should never expire
     * Explicit deletion use separate logic
     */
    if (!isSelfOriginatedUpdate && selfOriginatedKeyVals_.count(key) > 0) {
      continue;
    }

    if (*value.ttl() != Constants::kTtlInfinity) {
      TtlCountdownQueueEntry queueEntry;
      queueEntry.expiryTime = std::chrono::steady_clock::now() +
          std::chrono::milliseconds(*value.ttl());
      queueEntry.key = key;
      queueEntry.version = *value.version();
      queueEntry.ttlVersion = *value.ttlVersion();
      queueEntry.originatorId = *value.originatorId();

      if ((ttlCountdownQueue_.empty() or
           (queueEntry.expiryTime <= ttlCountdownQueue_.top().expiryTime)) and
          ttlCountdownTimer_) {
        // Reschedule the shorter timeout
        ttlCountdownTimer_->scheduleTimeout(
            std::chrono::milliseconds(*value.ttl()));
      }

      /*
       * ATTN: ttlCountdownHandleMap_ uses a tuple of key and originatorId as
       * its key. We want to replace the existing entry in ttlCountdownQueue_
       * with the latest version and ttlVersion. So we skip the equality check
       * for version and ttlVersion.
       */
      TtlCountdownHandleKey handleKey{key, *value.originatorId()};
      auto it = ttlCountdownHandleMap_.find(handleKey);
      if (it != ttlCountdownHandleMap_.end()) {
        ttlCountdownQueue_.update(it->second, queueEntry);
      } else {
        ttlCountdownHandleMap_[std::move(handleKey)] =
            ttlCountdownQueue_.push(queueEntry);
      }
    }
  }
  // record telemetry of the queue size and handle map
  fb303::fbData->setCounter(
      "kvstore.ttl_countdown_queue_size." + area_, ttlCountdownQueue_.size());
  fb303::fbData->setCounter(
      "kvstore.ttl_countdown_handle_map_size." + area_,
      ttlCountdownHandleMap_.size());
}

// loop through all key/vals and count the size of KvStoreDB (per area)
template <class ClientType>
size_t
KvStoreDb<ClientType>::getKeyValsSize() const {
  size_t size = 0;
  if (kvStore_.empty()) {
    return size;
  }
  // calculate total of struct members with fixed size once at the beginning
  size_t fixed_size =
      kvStore_.size() * (sizeof(std::string) + sizeof(thrift::Value));

  // loop through all key/vals and add size of each KV entry
  for (auto const& [key, value] : kvStore_) {
    size += key.size() + value.originatorId()->size() + value.value()->size();
  }
  size += fixed_size;

  return size;
}

/*
 * build publication out of the requested keys (per request)
 * if not keys provided, will return publication with empty keyVals
 */
template <class ClientType>
thrift::Publication
KvStoreDb<ClientType>::getKeyVals(std::vector<std::string> const& keys) {
  thrift::Publication thriftPub;
  thriftPub.area() = area_;

  for (auto const& key : keys) {
    // if requested key if found, respond with version and value
    auto it = kvStore_.find(key);
    if (it != kvStore_.end()) {
      // copy here
      thriftPub.keyVals()[key] = it->second;
    }
  }
  return thriftPub;
}

/*
 * This function serves the purpose of periodically scanning peers in
 * IDLE state and promote them to SYNCING state. The initial dump will
 * happen in async nature to unblock KvStore to process other requests.
 */
template <class ClientType>
void
KvStoreDb<ClientType>::requestThriftPeerSync() {
  OPENR_PROFILE("KvStore::requestThriftPeerSync");
  // minimal timeout for next run
  auto timeout = kvParams_.syncMaxBackoff;

  // pre-fetch of peers in "SYNCING" state for later calculation
  uint32_t numThriftPeersInSync =
      getPeersByState(thrift::KvStorePeerState::SYNCING).size();

  /*
   * Lazily build KeyDumpParams only when needed (i.e., when there's a peer to
   * sync). Once built, reuse for all peers.
   */
  std::optional<thrift::KeyDumpParams> params;
  std::optional<thrift::KeyDumpParams> fabricExternalParams;

  // Scan over thriftPeers to promote IDLE peers to SYNCING
  for (auto& [peerName, thriftPeer] : thriftPeers_) {
    auto& peerSpec = thriftPeer.peerSpec; // thrift::PeerSpec
    const auto& expBackoff = thriftPeer.expBackoff;

    // ignore peers in state other than IDLE
    if (*peerSpec.state() != thrift::KvStorePeerState::IDLE) {
      continue;
    }

    // update the global minimum timeout value for next try
    if (!expBackoff.canTryNow()) {
      timeout = std::min(timeout, expBackoff.getTimeRemainingUntilRetry());
      continue;
    }

    // create thrift client and do backoff if can't go through
    if (!thriftPeer.getOrCreateThriftClient(evb_, kvParams_.maybeIpTos)) {
      timeout = std::min(timeout, expBackoff.getTimeRemainingUntilRetry());
      continue;
    }

    // state transition
    auto oldState = *peerSpec.state();
    peerSpec.state() = getNextState(oldState, KvStorePeerEvent::PEER_ADD);
    peerSpec.stateEpochTimeMs() = getTimeSinceEpochMs();
    logStateTransitionWithCounterPublication(
        peerName, oldState, *peerSpec.state());

    // mark peer from IDLE -> SYNCING
    numThriftPeersInSync += 1;

    // record telemetry for initial full-sync
    fb303::fbData->addStatValue(
        "kvstore.thrift.num_full_sync", 1, fb303::COUNT);

    XLOGF(
        INFO,
        "{}[Thrift Sync] Initiating full-sync request for peer: {}",
        AreaTag(),
        peerName);

    std::optional<thrift::KeyDumpParams>* paramsToSend =
        kvParams_.fabricConfig.has_value() &&
            !kvParams_.fabricConfig->isFabric(peerName)
        ? &fabricExternalParams
        : &params;
    // Lazily build KeyDumpParams on first peer that needs syncing
    if (!paramsToSend->has_value()) {
      paramsToSend->emplace();
      KvStoreFilters kvFilters(
          std::vector<std::string>{}, /* keyPrefix list */
          std::set<std::string>{} /* originatorId list */,
          thrift::FilterOperator::OR,
          kvParams_.fabricConfig,
          peerName);
      // ATTN: dump hashes instead of full key-val pairs with values
      auto thriftPub = dumpHashWithFilters(area_, kvStore_, kvFilters);
      paramsToSend->value().keyValHashes() = *thriftPub.keyVals();
      paramsToSend->value().senderId() = kvParams_.nodeId;
    }

    // send request over thrift client and attach callback
    auto startTime = std::chrono::steady_clock::now();
    auto sf = thriftPeer.getKvStoreKeyValsFilteredAreaWrapper(
        paramsToSend->value(), area_);
    std::move(sf)
        .via(evb_->getEvb())
        .thenValue(
            [this, peer = peerName, startTime](thrift::Publication&& pub) {
              // state transition to INITIALIZED
              auto endTime = std::chrono::steady_clock::now();
              auto timeDelta =
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      endTime - startTime);
              processThriftSuccess(peer, std::move(pub), timeDelta);
            })
        .thenError([this, peer = peerName, startTime](
                       const folly::exception_wrapper& ew) {
          // state transition to IDLE
          processThriftFailure(
              peer,
              Constants::kTypeFullSync.toString(),
              fmt::format("FULL_SYNC failure with {}, {}", peer, ew.what()),
              startTime,
              detail::isTimeoutException(ew));
        });

    /*
     * in case pending peer size is over parallelSyncLimit,
     * wait until syncInitialBackoff before sending next round of sync
     */
    if (numThriftPeersInSync > parallelSyncLimitOverThrift_) {
      timeout = kvParams_.syncInitialBackoff;
      XLOGF(
          INFO,
          "{}[Thrift Sync] {} peers are syncing in progress. Over limit: {}",
          AreaTag(),
          numThriftPeersInSync,
          parallelSyncLimitOverThrift_);
      break;
    }
  } // for loop

  // process the rest after min timeout if NOT scheduled
  uint32_t numThriftPeersInIdle =
      getPeersByState(thrift::KvStorePeerState::IDLE).size();
  if (numThriftPeersInIdle > 0 or
      numThriftPeersInSync > parallelSyncLimitOverThrift_) {
    XLOGF_IF(
        INFO,
        numThriftPeersInIdle,
        "{}[Thrift Sync] {} idle peers require full-sync. Schedule after: {}ms",
        AreaTag(),
        numThriftPeersInIdle,
        timeout.count());
    thriftSyncTimer_->scheduleTimeout(std::chrono::milliseconds(timeout));
  }
}

/*
 * This function will process the full-dump response from peers:
 *  1) Merge peer's publication with local KvStoreDb;
 *  2) Send a finalized full-sync to peer for missing keys;
 *  3) Exponetially update number of peers to SYNC in parallel;
 *  4) Promote KvStorePeerState from SYNCING -> INITIALIZED;
 */
template <class ClientType>
void
KvStoreDb<ClientType>::processThriftSuccess(
    std::string const& peerName,
    thrift::Publication&& pub,
    std::chrono::milliseconds timeDelta) {
  // check if this kvStore is destructed and stop processing callbacks
  if (isStopped_) {
    return;
  }

  // check if it is valid peer(i.e. peer removed in process of syncing)
  if (!thriftPeers_.count(peerName)) {
    XLOGF(
        WARNING,
        "{}[Thrift Sync] Invalid peer: {}. Skip state transition.",
        AreaTag(),
        peerName);
    return;
  }

  /*
   * ATTN: In parallel link case, peer state can be set to IDLE when
   *       parallel adj comes up before the previous full-sync response
   *       being received. KvStoreDb will ignore the old full-sync
   *       response and will rely on the new full-sync response to
   *       promote the state.
   */
  auto& peer = thriftPeers_.at(peerName);
  if (*peer.peerSpec.state() == thrift::KvStorePeerState::IDLE) {
    XLOGF(
        WARNING,
        "{}[Thrift Sync] Ignore response from: {} due to IDLE state.",
        AreaTag(),
        peerName);
    return;
  }

  auto numMissingKeys =
      pub.tobeUpdatedKeys().has_value() ? pub.tobeUpdatedKeys()->size() : 0;
  auto numReceivedKeys = pub.keyVals()->size();

  /*
   * ATTN: `peerName` is MANDATORY to fulfill the finialized
   *       full-sync with peers.
   */
  const auto mergeResult = mergePublication(
      pub, false /* remote update */, peerName /* request finalized sync */);

  const auto kvUpdateCnt = mergeResult.keyVals()->size();

  // record telemetry for thrift calls
  fb303::fbData->addStatValue(
      "kvstore.thrift.num_full_sync_success", 1, fb303::COUNT);
  fb303::fbData->addStatValue(
      "kvstore.thrift.full_sync_duration_ms", timeDelta.count(), fb303::AVG);
  fb303::fbData->addStatValue(
      "kvstore.thrift.num_missing_keys", numMissingKeys, fb303::SUM);
  fb303::fbData->addStatValue(
      "kvstore.thrift.num_keyvals_update", kvUpdateCnt, fb303::SUM);

  XLOGF(
      INFO,
      "{}[Thrift Sync] Full-sync response received from: {} with {} key-vals and {} missing keys. Incurred {} key-value updates. Processing time: {}ms",
      AreaTag(),
      peerName,
      numReceivedKeys,
      numMissingKeys,
      kvUpdateCnt,
      timeDelta.count());

  // State transition
  auto oldState = *peer.peerSpec.state();
  peer.peerSpec.state() =
      getNextState(oldState, KvStorePeerEvent::SYNC_RESP_RCVD);

  if (oldState != *peer.peerSpec.state()) {
    peer.peerSpec.stateEpochTimeMs() = getTimeSinceEpochMs();
    if (*peer.peerSpec.state() == thrift::KvStorePeerState::INITIALIZED) {
      peer.peerSpec.flaps() = *peer.peerSpec.flaps() + 1;
    }
  }
  logStateTransitionWithCounterPublication(
      peerName, oldState, *peer.peerSpec.state());

  // Log full-sync event via replicate queue
  logSyncEvent(peerName, timeDelta);

  /*
   * Successfully received full-sync response. Double the parallel
   * sync limit. This is to:
   *  1) accelerate the rest of pending full-syncs if any;
   *  2) assume subsequeny sync diff will be small in traffic amount;
   */
  parallelSyncLimitOverThrift_ = std::min(
      2 * parallelSyncLimitOverThrift_,
      Constants::kMaxFullSyncPendingCountThreshold);

  /*
   * Schedule another round of `thriftSyncTimer_` full-sync request if
   * there is still peer in IDLE state. If no IDLE peer, cancel timeout.
   */
  uint32_t numThriftPeersInIdle =
      getPeersByState(thrift::KvStorePeerState::IDLE).size();
  if (numThriftPeersInIdle > 0) {
    thriftSyncTimer_->scheduleTimeout(std::chrono::milliseconds(0));
  } else {
    thriftSyncTimer_->cancelTimeout();
  }

  // Fully synced with peers, check whether initial sync is completed.
  if (!initialSyncCompleted_) {
    processInitializationEvent();
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::processInitializationEvent() {
  int initialSyncSuccessCnt = 0;
  int initialSyncFailureCnt = 0;
  for (const auto& [peerName, peerStore] : thriftPeers_) {
    if (*peerStore.peerSpec.state() == thrift::KvStorePeerState::INITIALIZED) {
      // Achieved INITIALIZED state.
      ++initialSyncSuccessCnt;
    } else if (peerStore.numThriftApiErrors > 0) {
      // Running into THRIFT_API_ERROR is treated as sync completion signal.
      ++initialSyncFailureCnt;
    } else {
      /*
       * Return if there are peers still in IDLE/SYNCING state and no thrift
       * errors have occured yet.
       */
      return;
    }
  }

  // Sync with all peers are completed.
  initialSyncCompleted_ = true;

  XLOGF(
      INFO,
      "{}[Initialization] KvStore synchronization completed with {} peers fully synced and {} peers failed with Thrift errors.",
      AreaTag(),
      initialSyncSuccessCnt,
      initialSyncFailureCnt);

  // Trigger KvStore callback.
  initialKvStoreSyncedCallback_();
}

/*
 * This function will process the exception hit during full-dump:
 *  1) Change peer state from current state to IDLE due to exception;
 *  2) Schedule syncTimer to pick IDLE peer up if NOT scheduled;
 */
template <class ClientType>
void
KvStoreDb<ClientType>::processThriftFailure(
    std::string const& peerName,
    std::string const& type,
    folly::fbstring const& exceptionStr,
    std::chrono::steady_clock::time_point startTime,
    bool isTimeout) {
  auto endTime = std::chrono::steady_clock::now();
  auto timeDelta = std::chrono::duration_cast<std::chrono::milliseconds>(
      endTime - startTime);

  // record telemetry for thrift calls
  fb303::fbData->addStatValue(
      fmt::format("kvstore.thrift.num_{}_failure", type), 1, fb303::COUNT);
  if (isTimeout) {
    fb303::fbData->addStatValue(
        fmt::format("kvstore.thrift.num_{}_timeout", type), 1, fb303::COUNT);
  }
  fb303::fbData->addStatValue(
      fmt::format("kvstore.thrift.{}_duration_ms", type),
      timeDelta.count(),
      fb303::AVG);

  // check if this kvStore is destructed and stop processing callbacks
  if (isStopped_) {
    return;
  }

  // check if it is valid peer(i.e. peer removed in process of syncing)
  auto it = thriftPeers_.find(peerName);
  if (it == thriftPeers_.end()) {
    return;
  }

  XLOGF(
      INFO,
      "{}Exception: {}. Processing time: {}ms.",
      AreaTag(),
      exceptionStr,
      timeDelta.count());

  auto& peer = it->second;
  ++peer.numThriftApiErrors;
  disconnectPeer(peer, KvStorePeerEvent::THRIFT_API_ERROR);
}

template <class ClientType>
void
KvStoreDb<ClientType>::disconnectPeer(
    KvStorePeer& peer, KvStorePeerEvent const& event) {
  // we want to correct inconsistency fast
  if (event != KvStorePeerEvent::INCONSISTENCY_DETECTED) {
    peer.expBackoff.reportError(); // apply exponential backoff
  }

  /*
   * reset client to reconnect later in next batch of thriftSyncTimer_
   * scanning
   */
  peer.plainTextClient.reset();
  if (kvParams_.enable_secure_thrift_client) {
    peer.secureClient.reset();
  }

  // state transition
  auto oldState = *peer.peerSpec.state();
  peer.peerSpec.state() = getNextState(oldState, event);

  if (oldState != *peer.peerSpec.state()) {
    peer.peerSpec.stateEpochTimeMs() = getTimeSinceEpochMs();
    if (oldState == thrift::KvStorePeerState::INITIALIZED) {
      peer.peerSpec.flaps() = *peer.peerSpec.flaps() + 1;
    }
  }
  logStateTransitionWithCounterPublication(
      peer.nodeName, oldState, *peer.peerSpec.state());

  /*
   * Thrift error is treated as a completion signal of syncing with peer.
   * Check whether initial sync is completed.
   */
  if (!initialSyncCompleted_) {
    processInitializationEvent();
  }

  /*
   * Schedule another round of `thriftSyncTimer_` in case it is
   * NOT scheduled.
   */
  if (!thriftSyncTimer_->isScheduled()) {
    thriftSyncTimer_->scheduleTimeout(std::chrono::milliseconds(0));
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::addThriftPeers(
    folly::F14FastMap<std::string, thrift::PeerSpec> const& peers) {
  // kvstore external sync over thrift port of knob enabled
  for (auto const& [peerName, newPeerSpec] : peers) {
    auto const& peerAddr = *newPeerSpec.peerAddr();

    // try to connect with peer
    auto peerIter = thriftPeers_.find(peerName);
    if (peerIter != thriftPeers_.end()) {
      XLOGF(
          INFO,
          "{}[Peer Update] {} is updated with peerAddr: {}",
          AreaTag(),
          peerName,
          peerAddr);

      const auto& oldPeerSpec = peerIter->second.peerSpec;
      if (*oldPeerSpec.peerAddr() != *newPeerSpec.peerAddr()) {
        /*
         * case1: peerSpec updated(i.e. parallel adjacencies can
         *        potentially have peerSpec updated by LM)
         */
        XLOGF(
            INFO,
            "{}[Peer Update] peerAddr is updated from: {} to: {}",
            AreaTag(),
            *oldPeerSpec.peerAddr(),
            peerAddr);
      } else {
        // case2. new peer came up (previsously shut down ungracefully)
        XLOGF(
            WARNING,
            "{}[Peer Update] new peer {} comes up. Previously shutdown non-gracefully",
            AreaTag(),
            peerName);
      }
      logStateTransitionWithCounterPublication(
          peerName,
          *peerIter->second.peerSpec.state(),
          thrift::KvStorePeerState::IDLE);

      peerIter->second.peerSpec = newPeerSpec; // update peerSpec
      peerIter->second.peerSpec.state() =
          thrift::KvStorePeerState::IDLE; // set IDLE initially

      peerIter->second.peerSpec.stateEpochTimeMs() = getTimeSinceEpochMs();
      peerIter->second.peerSpec.flaps() = -1;

      peerIter->second.plainTextClient.reset(); // destruct thriftClient
      if (kvParams_.enable_secure_thrift_client) {
        peerIter->second.secureClient.reset();
      }
    } else {
      // case 3: found a new peer coming up
      XLOGF(
          INFO,
          "{}[Peer Add] {} is added with peerAddr: {}",
          AreaTag(),
          peerName,
          peerAddr);

      KvStorePeer peer(
          peerName,
          AreaTag(),
          newPeerSpec,
          ExponentialBackoff<std::chrono::milliseconds>(
              kvParams_.syncInitialBackoff, kvParams_.syncMaxBackoff),
          kvParams_);
      peer.peerSpec.stateEpochTimeMs() = getTimeSinceEpochMs();
      peer.peerSpec.flaps() = -1;
      thriftPeers_.emplace(peerName, std::move(peer));
    }

    // create thrift client and do backoff if can't go through
    auto& thriftPeer = thriftPeers_.at(peerName);
    thriftPeer.getOrCreateThriftClient(evb_, kvParams_.maybeIpTos);
  } // for loop

  // kick off thriftSyncTimer_ if not yet to asyc process full-sync
  if (!thriftSyncTimer_->isScheduled()) {
    thriftSyncTimer_->scheduleTimeout(std::chrono::milliseconds(0));
  }
}

template <class ClientType>
std::map<std::string, int64_t>
KvStoreDb<ClientType>::getCounters() const {
  std::map<std::string, int64_t> counters;

  // Add some more flat counters
  counters["kvstore.num_keys"] = kvStore_.size();
  counters["kvstore.num_peers"] = thriftPeers_.size();

  /*
   * ATTN: counter with [Area] tag has two layers of counters. For instance,
   *
   *  1) kvstore.num_expiring_keys
   *  2) kvstore.num_expiring_keys.<areaId>
   *
   * item 1) will be used for general monitoring for overall KvStore instance,
   * aka, alerting threshold setting;
   * item 2) will be used to peek into specific module for debugging purpose;
   */
  auto maybeNumFloodPeers = fb303::fbData->getCounterIfExists(
      fmt::format("kvstore.num_flood_peers.{}.sum.60", area_));
  auto maybeNumExpiringKeys = fb303::fbData->getCounterIfExists(
      fmt::format("kvstore.num_expiring_keys.{}.sum.60", area_));
  counters["kvstore.num_flood_peers"] =
      maybeNumFloodPeers.hasValue() ? maybeNumFloodPeers.value() : 0;
  counters["kvstore.num_expiring_keys"] =
      maybeNumExpiringKeys.hasValue() ? maybeNumExpiringKeys.value() : 0;

  return counters;
}

template <class ClientType>
void
KvStoreDb<ClientType>::delThriftPeers(std::vector<std::string> const& peers) {
  for (auto const& peerName : peers) {
    auto peerIter = thriftPeers_.find(peerName);
    if (peerIter == thriftPeers_.end()) {
      XLOGF(
          ERR,
          "{}[Peer Delete] try to delete non-existing peer: {}. Skip.",
          AreaTag(),
          peerName);
      continue;
    }
    const auto& peerSpec = peerIter->second.peerSpec;

    XLOGF(
        INFO,
        "{}[Peer Delete] {} is detached from peerAddr: {}",
        AreaTag(),
        peerName,
        *peerSpec.peerAddr());

    // destroy peer info
    peerIter->second.plainTextClient.reset();
    if (kvParams_.enable_secure_thrift_client) {
      peerIter->second.secureClient.reset();
    }
    thriftPeers_.erase(peerIter);
  }
}

// dump all peers we are subscribed to
template <class ClientType>
thrift::PeersMap
KvStoreDb<ClientType>::dumpPeers() {
  thrift::PeersMap peers;
  for (auto& [peerName, thriftPeer] : thriftPeers_) {
    thriftPeer.peerSpec.stateElapsedTimeMs() =
        getTimeSinceEpochMs() - *thriftPeer.peerSpec.stateEpochTimeMs();

    peers.emplace(peerName, thriftPeer.peerSpec);
  }
  return peers;
}

template <class ClientType>
void
KvStoreDb<ClientType>::cleanupTtlCountdownQueue() {
  // record all expired keys
  std::vector<std::string> expiredKeys;
  auto now = std::chrono::steady_clock::now();

  // Iterate through ttlCountdownQueue_ until the top expires in the future
  while (!ttlCountdownQueue_.empty()) {
    auto top = ttlCountdownQueue_.top();
    if (top.expiryTime > now) {
      // Nothing in queue worth evicting
      break;
    }
    auto it = kvStore_.find(top.key);
    if (it != kvStore_.end() && *it->second.version() == top.version &&
        *it->second.originatorId() == top.originatorId &&
        *it->second.ttlVersion() == top.ttlVersion) {
      expiredKeys.emplace_back(top.key);
      XLOGF(
          WARNING,
          "{}Delete expired (key, version, originatorId, ttlVersion, ttl, node) ({}, {}, {}, {}, {}, {})",
          AreaTag(),
          top.key,
          *it->second.version(),
          *it->second.originatorId(),
          *it->second.ttlVersion(),
          *it->second.ttl(),
          kvParams_.nodeId);
      logKvEvent("KEY_EXPIRE", top.key);
      kvStore_.erase(it);
    }
    ttlCountdownHandleMap_.erase(
        TtlCountdownHandleKey{top.key, top.originatorId});
    ttlCountdownQueue_.pop();
  }

  // Reschedule based on most recent timeout
  if (!ttlCountdownQueue_.empty()) {
    ttlCountdownTimer_->scheduleTimeout(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            ttlCountdownQueue_.top().expiryTime - now));
  }
  fb303::fbData->setCounter(
      "kvstore.ttl_countdown_queue_size." + area_, ttlCountdownQueue_.size());
  fb303::fbData->setCounter(
      "kvstore.ttl_countdown_handle_map_size." + area_,
      ttlCountdownHandleMap_.size());
  if (expiredKeys.empty()) {
    // no key expires
    return;
  }

  fb303::fbData->addStatValue(
      "kvstore.expired_key_vals", expiredKeys.size(), fb303::SUM);

  /*
   * ATTN: expired key will be ONLY notified to local subscribers
   *       via replicate-queue. KvStore will NOT flood publication
   *       with expired keys ONLY to external peers.
   */
  thrift::Publication expiredKeysPub{};
  expiredKeysPub.expiredKeys() = std::move(expiredKeys);
  expiredKeysPub.area() = area_;
  floodPublication(std::move(expiredKeysPub));
}

template <class ClientType>
void
KvStoreDb<ClientType>::bufferPublication(thrift::Publication&& publication) {
  fb303::fbData->addStatValue("kvstore.rate_limit_suppress", 1, fb303::COUNT);
  fb303::fbData->addStatValue(
      "kvstore.rate_limit_keys", publication.keyVals()->size(), fb303::AVG);
  std::optional<std::string> floodRootId{std::nullopt};
  // update or add keys
  for (auto const& [key, _] : *publication.keyVals()) {
    publicationBuffer_[floodRootId].emplace(key);
  }
  for (auto const& key : *publication.expiredKeys()) {
    publicationBuffer_[floodRootId].emplace(key);
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::floodBufferedUpdates() {
  if (!publicationBuffer_.size()) {
    return;
  }

  // merged-publications to be sent
  std::vector<thrift::Publication> publications;

  // merge publication per root-id
  for (const auto& [rootId, keys] : publicationBuffer_) {
    thrift::Publication publication{};
    for (const auto& key : keys) {
      auto kvStoreIt = kvStore_.find(key);
      if (kvStoreIt != kvStore_.end()) {
        publication.keyVals()->emplace(make_pair(key, kvStoreIt->second));
      } else {
        publication.expiredKeys()->emplace_back(key);
      }
    }
    publications.emplace_back(std::move(publication));
  }

  publicationBuffer_.clear();

  for (auto& pub : publications) {
    /*
     * when sending out merged publication, we maintain orginal-root-id
     * we act as a forwarder, NOT an initiator.
     */
    floodPublication(std::move(pub), false /* rate-limit */);
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::finalizeFullSync(
    const folly::F14FastSet<std::string>& keys, const std::string& senderId) {
  // build keyval to be sent
  thrift::Publication updates;
  for (const auto& key : keys) {
    const auto& it = kvStore_.find(key);
    if (it != kvStore_.end()) {
      updates.keyVals()->emplace(key, it->second);
    }
  }

  /*
   * Update ttl values to remove expiring keys. Ignore the response if no
   * keys to be sent
   */
  updatePublicationTtl(ttlCountdownQueue_, kvParams_.ttlDecr, updates);
  if (!updates.keyVals()->size()) {
    return;
  }

  // Build params for final sync of 3-way handshake
  thrift::KeySetParams params;
  params.keyVals() = std::move(*updates.keyVals());
  params.timestamp_ms() = getUnixTimeStampMs();
  params.nodeIds() = {kvParams_.nodeId};

  auto peerIt = thriftPeers_.find(senderId);
  if (peerIt == thriftPeers_.end()) {
    XLOGF(
        ERR,
        "{}[Thrift Sync] Invalid peer: {} to do finalize sync with. Skip it.",
        AreaTag(),
        senderId);
    return;
  }

  auto& thriftPeer = peerIt->second;
  if (*thriftPeer.peerSpec.state() == thrift::KvStorePeerState::IDLE or
      ((!thriftPeer.plainTextClient)) or
      (kvParams_.enable_secure_thrift_client && !thriftPeer.secureClient)) {
    /*
     * TODO: evaluate the condition later to add to pending collection
     * peer in thriftPeers collection can still be in IDLE state.
     * Skip final full-sync with those peers.
     */
    return;
  }
  params.senderId() = kvParams_.nodeId;
  XLOGF(
      INFO,
      "{}[Thrift Sync] Finalize full-sync back to: {} with {} keys",
      AreaTag(),
      senderId,
      keys.size());

  // record telemetry for thrift calls
  fb303::fbData->addStatValue(
      fmt::format(
          "kvstore.thrift.num_{}",
          Constants::kTypeFinalizedFullSync.toString()),
      1,
      fb303::COUNT);

  auto startTime = std::chrono::steady_clock::now();

  params.timestamp_ms() = std::chrono::duration_cast<std::chrono::milliseconds>(
                              startTime.time_since_epoch())
                              .count();

  thrift::KeySetParams* paramsToSend = &params;
  std::unique_ptr<thrift::KeySetParams> fabricParams = nullptr;
  bool isFabricExternal = kvParams_.fabricConfig.has_value() &&
      !kvParams_.fabricConfig->isFabric(senderId);
  if (isFabricExternal) {
    fabricParams = makeFabricParam(/*publication=*/updates,
                                   /*senderId=*/kvParams_.nodeId);
    fabricParams->nodeIds() = {kvParams_.nodeId};
    paramsToSend = fabricParams.get();
  }
  auto sf = thriftPeer.setKvStoreKeyValsWrapper(area_, *paramsToSend);
  std::move(sf)
      .via(evb_->getEvb())
      .thenValue([this, senderId, startTime](folly::Unit&&) {
        XLOGF(
            DBG4,
            "{}[Thrift Sync] Finalize full-sync ack received from peer: {}",
            AreaTag(),
            senderId);

        auto endTime = std::chrono::steady_clock::now();
        auto timeDelta = std::chrono::duration_cast<std::chrono::milliseconds>(
            endTime - startTime);

        // record telemetry for thrift calls
        fb303::fbData->addStatValue(
            fmt::format(
                "kvstore.thrift.num_{}_success",
                Constants::kTypeFinalizedFullSync.toString()),
            1,
            fb303::COUNT);
        fb303::fbData->addStatValue(
            fmt::format(
                "kvstore.thrift.{}_duration_ms",
                Constants::kTypeFinalizedFullSync.toString()),
            timeDelta.count(),
            fb303::AVG);
      })
      .thenError(
          [this, senderId, startTime](const folly::exception_wrapper& ew) {
            // state transition to IDLE
            processThriftFailure(
                senderId,
                Constants::kTypeFinalizedFullSync.toString(),
                fmt::format(
                    "FINALIZED_SYNC failure with {}, {}", senderId, ew.what()),
                startTime,
                detail::isTimeoutException(ew));
          });
}

template <class ClientType>
folly::F14FastSet<std::string>
KvStoreDb<ClientType>::getFloodPeers() {
  /*
   * flood-peers:
   *  1) SPT-peers;
   *  2) peers-who-does-not-support-DUAL;
   */
  folly::F14FastSet<std::string> floodPeers;
  for (const auto& [peerName, peer] : thriftPeers_) {
    floodPeers.emplace(peerName);
  }
  return floodPeers;
}

template <class ClientType>
uint16_t
KvStoreDb<ClientType>::getProtocolType(const KvStorePeer& peer) const {
  auto* client = peer.kvParams_.enable_secure_thrift_client
      ? peer.secureClient.get()
      : peer.plainTextClient.get();
  if (client && client->getChannel()) {
    return client->getChannel()->getProtocolId();
  }
  return apache::thrift::protocol::T_COMPACT_PROTOCOL;
}

template <class ClientType>
apache::thrift::SerializedRequest
KvStoreDb<ClientType>::serializeRequest(
    const uint16_t protocolType,
    thrift::KeySetParams& params,
    const std::string& area) const {
  using SetKvStoreKeyVals_PArgs = apache::thrift::ThriftPresult<
      false,
      apache::thrift::FieldData<
          1,
          apache::thrift::type_class::structure,
          openr::thrift::KeySetParams*>,
      apache::thrift::
          FieldData<2, apache::thrift::type_class::string, std::string*>>;

  std::string areaCopy = area;
  return apache::thrift::detail::ac::withProtocolWriter(
      protocolType, [&](auto&& prot) -> apache::thrift::SerializedRequest {
        using PW = std::decay_t<decltype(prot)>;
        SetKvStoreKeyVals_PArgs args;
        args.template get<0>().value = &params;
        args.template get<1>().value = &areaCopy;
        const auto sizer = [&](PW* p) { return args.serializedSizeZC(p); };
        const auto writer = [&](PW* p) { args.write(p); };
        apache::thrift::transport::THeader header;
        return apache::thrift::preprocessSendT<PW>(
            &prot,
            apache::thrift::RpcOptions{},
            nullptr,
            header,
            "setKvStoreKeyVals",
            writer,
            sizer,
            0);
      });
}

template <class ClientType>
void
KvStoreDb<ClientType>::floodPublication(
    thrift::Publication&& publication, bool rateLimit) {
  // rate limit if configured
  if (floodLimiter_ && rateLimit && !floodLimiter_->consume(1)) {
    bufferPublication(std::move(publication));
    pendingPublicationTimer_->scheduleTimeout(
        Constants::kFloodPendingPublication);
    return;
  }
  // merge with buffered publication and flood
  if (publicationBuffer_.size()) {
    bufferPublication(std::move(publication));
    return floodBufferedUpdates();
  }
  /*
   * Update ttl on keys we are trying to advertise. Also remove keys which
   * are about to expire.
   */
  updatePublicationTtl(ttlCountdownQueue_, kvParams_.ttlDecr, publication);

  // If there are no changes then return
  if (publication.keyVals()->empty() && publication.expiredKeys()->empty()) {
    return;
  }

  /*
   * Find from whom we might have got this publication. Last entry is our ID
   * and hence second last entry is the node from whom we get this
   * publication
   */
  std::optional<std::string> senderId;
  if (publication.nodeIds().has_value() && publication.nodeIds()->size()) {
    senderId = publication.nodeIds()->back();
  }
  if (!publication.nodeIds().has_value()) {
    publication.nodeIds() = std::vector<std::string>{};
  }
  publication.nodeIds()->emplace_back(kvParams_.nodeId);

  // Stamp before the queue push so the chain reaches Decision.
  if (publication.perfEvents().has_value()) {
    addPerfEvent(
        *publication.perfEvents(), kvParams_.nodeId, "KVSTORE_HANDOFF");
  }

  // Flood publication to internal subscribers
  kvParams_.kvStoreUpdatesQueue.push(publication);
  fb303::fbData->addStatValue("kvstore.num_updates", 1, fb303::COUNT);

  // Process potential update to self-originated key-vals
  processPublicationForSelfOriginatedKey(publication);

  // Flood keyValue ONLY updates to external neighbors
  if (publication.keyVals()->empty()) {
    return;
  }

  /*
   * Log keys being flooded only if DBG2 is enabled to avoid expensive
   * computation when logging is disabled
   */
  if (XLOG_IS_ON(DBG2)) {
    auto keysToUpdate = folly::gen::from(*publication.keyVals()) |
        folly::gen::get<0>() | folly::gen::as<std::vector<std::string>>();
    XLOGF(
        DBG2,
        "{}Flood publication from: {} to peers with: {} key-vals. Updated keys: {}",
        AreaTag(),
        kvParams_.nodeId,
        keysToUpdate.size(),
        folly::join(",", keysToUpdate));
  }

  // prepare thrift structure for flooding purpose
  thrift::KeySetParams params;
  params.keyVals() = *publication.keyVals();
  params.nodeIds().copy_from(publication.nodeIds());
  params.timestamp_ms() = getUnixTimeStampMs();
  params.senderId() = kvParams_.nodeId;
  // Param representing the whole fabric. Gets created if needed.
  std::unique_ptr<thrift::KeySetParams> fabricParams = nullptr;

  /*
   * Buffers to cache serialized (and, when flood pre-compression is enabled,
   * pre-compressed) requests. Serialized once per (protocol, fabric) and shared
   * across all peers to avoid redundant per-peer work.
   */
  using FloodCacheKey = std::pair<uint16_t, bool>;
  folly::F14NodeMap<FloodCacheKey, FloodBuffer> floodBuffers;

  /*
   * Backpressure (all-or-nothing per publication): decide once, up front,
   * whether the area has room. If already at/over the per-area flood memory
   * budget, defer the whole publication into the area-level pendingFloodKeys_
   * (coalesced, re-derived from KvStore and flooded on a later drain);
   * otherwise flood it to all peers without re-checking mid-loop. The check
   * ignores this publication's own size, so a flood that starts just under
   * budget may push the total over by its serialized buffers.
   *
   * The whole memory-budget / backpressure workflow is gated behind
   * enable_flood_pub_pre_compression; when disabled floodNow is always true, so
   * we keep the original workflow of flooding to all peers with no deferral.
   */
  const bool floodNow = !kvParams_.enable_flood_pub_pre_compression ||
      areaOutstandingFloodBytes_ < kvParams_.floodMemBudgetBytes;

  /*
   * Publish before charging this publication, so outstanding_bytes reports the
   * pressure the decision above was taken against rather than the size of the
   * flood we are about to send.
   */
  publishFloodBackpressureState();

  if (!floodNow) {
    /*
     * Deferred (area at/over budget): record the whole publication once in the
     * area-level pending set. Flooding is all-or-nothing, so every peer would
     * get the same keys; one set (bounded by KvStore size) suffices. It is
     * re-derived from KvStore and flooded to all peers on a later drain. Note
     * non-INITIALIZED peers are still handled below via
     * pendingKeysDuringInitialization, which is independent of the flood
     * budget.
     */
    if (pendingFloodKeys_.empty()) {
      // Start of a backpressure episode (pending goes empty -> non-empty).
      pendingFloodSince_ = std::chrono::steady_clock::now();
      addFloodStat("kvstore.flood.backpressure_engaged", 1, fb303::COUNT);
    }
    for (auto const& [key, _] : *params.keyVals()) {
      pendingFloodKeys_.insert(key);
    }
    addFloodStat(
        "kvstore.flood.num_deferred_keys",
        params.keyVals()->size(),
        fb303::SUM);
    // Republish now that pendingFloodKeys_ has grown, so the watermark sees it.
    publishFloodBackpressureState();
    /*
     * Safety net: normally an in-flight flood RPC's completion drains these,
     * but arm the drain timer too so a lost completion can't strand them (the
     * timer reconciles the leaked budget and drains).
     */
    armFloodDrainTimer();
  }
  for (auto& [peerName, thriftPeer] : thriftPeers_) {
    if (senderId.has_value() && senderId.value() == peerName) {
      /*
       * Do not flood towards senderId from whom we received this
       * publication
       */
      continue;
    }

    if (*thriftPeer.peerSpec.state() != thrift::KvStorePeerState::INITIALIZED) {
      /*
       * Skip flooding to those peers if peer has NOT finished
       * initial sync(i.e. promoted to `INITIALIZED`)
       * store key for flooding after intialized
       */
      for (auto const& [key, _] : *params.keyVals()) {
        thriftPeer.pendingKeysDuringInitialization.insert(key);
      }
      continue;
    }

    if (!floodNow) {
      /*
       * Deferred: recorded once in the area-level pending set above; drained
       * when budget frees.
       */
      continue;
    }

    const bool isFabricExternal = kvParams_.fabricConfig.has_value() &&
        !kvParams_.fabricConfig->isFabric(peerName);
    if (isFabricExternal && !fabricParams) {
      fabricParams = makeFabricParam(publication, kvParams_.nodeId);
    }

    const uint16_t protocolType = getProtocolType(thriftPeer);
    FloodCacheKey cacheKey{protocolType, isFabricExternal};
    auto bufferIt = floodBuffers.find(cacheKey);
    if (bufferIt == floodBuffers.end()) {
      /*
       * Serialize once per (protocol, fabric); shared across peers, and
       * charged against the flood memory budget exactly once here rather than
       * once per peer.
       */
      bufferIt =
          floodBuffers
              .try_emplace(
                  cacheKey,
                  makeFloodBuffer(
                      protocolType, isFabricExternal ? *fabricParams : params))
              .first;
    }
    floodSerializedRequestToPeer(
        thriftPeer,
        bufferIt->second,
        protocolType,
        publication.keyVals()->size());
  }

  /*
   * Record recv->advertise latency (and the local-only PEER_FLOOD_COMPLETE
   * stamp) only when we actually flooded this publication. When deferred
   * (!floodNow) the flood happens later on drain, so instead remember the
   * earliest RECV_PUB timestamp among pending publications; drainPendingFloods
   * records the true latency (including the backpressure wait) once the
   * deferred keys are flooded.
   */
  recordFloodPerfEvents(publication, floodNow);
}

template <class ClientType>
void
KvStoreDb<ClientType>::recordFloodPerfEvents(
    thrift::Publication& publication, bool flooded) {
  if (!publication.perfEvents().has_value()) {
    return;
  }
  auto& events = *publication.perfEvents()->events();
  const auto it = std::find_if(events.begin(), events.end(), [](const auto& e) {
    return *e.eventDescr() == "RECV_PUB";
  });
  if (it != events.end()) {
    const int64_t recvTsMs = *it->unixTs();
    if (flooded) {
      recordRecvToAdvertiseLatencyMs(getUnixTimeStampMs() - recvTsMs);
    } else {
      /*
       * Deferred: the flood happens later on drain, so remember the earliest
       * RECV_PUB among pending publications instead. drainPendingFloods
       * records the true latency, including the backpressure wait, once the
       * deferred keys actually go out.
       */
      pendingFloodOldestRecvTsMs_ = pendingFloodOldestRecvTsMs_
          ? std::min(*pendingFloodOldestRecvTsMs_, recvTsMs)
          : recvTsMs;
    }
  }
  if (flooded) {
    addPerfEvent(
        *publication.perfEvents(), kvParams_.nodeId, "PEER_FLOOD_COMPLETE");
  }
}

template <class ClientType>
apache::thrift::SerializedRequest
KvStoreDb<ClientType>::serializeFloodRequest(
    uint16_t protocolType, thrift::KeySetParams& params) {
  apache::thrift::SerializedRequest serializedRequest =
      serializeRequest(protocolType, params, area_);
  if (kvParams_.enable_flood_pub_pre_compression) {
    serializedRequest.buffer =
        folly::compression::getCodec(folly::compression::CodecType::ZSTD, 1)
            ->compress(serializedRequest.buffer.get());
  }
  return serializedRequest;
}

template <class ClientType>
typename KvStoreDb<ClientType>::FloodBuffer
KvStoreDb<ClientType>::makeFloodBuffer(
    uint16_t protocolType, thrift::KeySetParams& params) {
  auto request = serializeFloodRequest(protocolType, params);
  /*
   * The flood memory budget is gated behind enable_flood_pub_pre_compression;
   * a null charge means this buffer is not accounted and its sends skip the
   * budget/drain workflow entirely.
   */
  std::shared_ptr<FloodByteCharge> charge{nullptr};
  if (kvParams_.enable_flood_pub_pre_compression) {
    /*
     * Charge allocated capacity, not logical compressed length. Folly trims
     * the visible compressed data without shrinking its backing IOBuf, so data
     * length can understate resident memory by orders of magnitude for highly
     * compressible publications.
     */
    charge = std::make_shared<FloodByteCharge>(
        this, floodCallbackState_, request.buffer->computeChainCapacity());
  }
  return FloodBuffer{std::move(request), std::move(charge)};
}

template <class ClientType>
void
KvStoreDb<ClientType>::floodSerializedRequestToPeer(
    KvStorePeer& peer,
    FloodBuffer& floodBuffer,
    uint16_t protocolType,
    size_t numKeyVals) {
  fb303::fbData->addStatValue("kvstore.thrift.num_flood_pub", 1, fb303::COUNT);
  fb303::fbData->addStatValue(
      "kvstore.thrift.num_flood_key_vals", numKeyVals, fb303::SUM);
  sendSerializedFloodToPeer(
      peer,
      *floodBuffer.request.buffer,
      protocolType,
      kvParams_.enable_flood_pub_pre_compression /* preCompressed */,
      std::chrono::steady_clock::now(),
      floodBuffer.charge);
}

template <class ClientType>
void
KvStoreDb<ClientType>::addFloodStat(
    const std::string& name, int64_t value, facebook::fb303::ExportType type) {
  fb303::fbData->addStatValue(name, value, type);
  fb303::fbData->addStatValue(fmt::format("{}.{}", name, area_), value, type);
}

template <class ClientType>
void
KvStoreDb<ClientType>::recordFloodByteWatermark() {
  recordFloodOutstandingBytes(areaOutstandingFloodBytes_);
  if (areaOutstandingFloodBytes_ > areaOutstandingFloodBytesMax_) {
    areaOutstandingFloodBytesMax_ = areaOutstandingFloodBytes_;
    fb303::fbData->setCounter(
        fmt::format("kvstore.flood.outstanding_bytes_max.{}", area_),
        areaOutstandingFloodBytesMax_);
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::publishFloodBackpressureState() {
  if (!kvParams_.enable_flood_pub_pre_compression) {
    return;
  }

  addFloodStat(
      "kvstore.flood.pending_keys", pendingFloodKeys_.size(), fb303::AVG);
  addFloodStat(
      "kvstore.flood.outstanding_bytes",
      areaOutstandingFloodBytes_,
      fb303::AVG);
  addFloodStat(
      "kvstore.flood.outstanding_rpcs", areaOutstandingFloodRpcs_, fb303::AVG);

  /*
   * Process-wide sticky peaks, plus per-area copies. setCounter (not a stat) so
   * the value survives arbitrary sampling intervals; see KvStoreUtil for why an
   * AVG stat cannot represent these.
   *
   * The byte watermark is primarily maintained by FloodByteCharge (peaks occur
   * on increment, which this call site never observes); it is refreshed here
   * too so a deferral that raises nothing still leaves both marks consistent.
   */
  recordFloodByteWatermark();
  recordFloodPendingKeys(pendingFloodKeys_.size());
  if (pendingFloodKeys_.size() > areaPendingFloodKeysMax_) {
    areaPendingFloodKeysMax_ = pendingFloodKeys_.size();
    fb303::fbData->setCounter(
        fmt::format("kvstore.flood.pending_keys_max.{}", area_),
        areaPendingFloodKeysMax_);
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::releaseFloodBytes(size_t bytes) {
  /*
   * Saturating subtract. ~FloodByteCharge matches its constructor's add
   * exactly once, so under normal operation this never clamps. It does clamp
   * after reconcileAndDrainPendingFloods zeroes the counter as a wedge
   * recovery while charges are still alive -- those charges then credit back
   * bytes that were already dropped. Clamping keeps that case a harmless
   * under-count instead of a size_t underflow to ~2^64, which would wedge the
   * area out of flooding permanently.
   */
  if (areaOutstandingFloodBytes_ >= bytes) {
    areaOutstandingFloodBytes_ -= bytes;
  } else {
    areaOutstandingFloodBytes_ = 0;
  }
}

template <class ClientType>
void
KvStoreDb<ClientType>::sendSerializedFloodToPeer(
    KvStorePeer& peer,
    const folly::IOBuf& serializedBuf,
    uint16_t protocolId,
    bool preCompressed,
    std::chrono::steady_clock::time_point startTime,
    std::shared_ptr<FloodByteCharge> charge) {
  /*
   * The flood memory budget / backpressure workflow is gated behind
   * enable_flood_pub_pre_compression. When disabled the caller hands us a null
   * charge and we keep the original workflow: just send, with no byte
   * accounting, deferral, or drain. The charge pointer is the single source of
   * truth here, so a knob flip while an RPC is in flight cannot desynchronize
   * the debit from its credit.
   */
  if (charge) {
    ++areaOutstandingFloodRpcs_;
  }

  /*
   * Accounting invariant (backpressure on): this send's reference on the
   * buffer's charge MUST be dropped exactly once, no matter how the send ends
   * -- the last reference dropped is what credits the bytes back. A leaked
   * reference permanently inflates areaOutstandingFloodBytes_ and, since
   * flooding is gated on it, would wedge the whole area out of flooding. To
   * guarantee this:
   *   - makeSemiFutureWith turns a *synchronous* throw from the send into a
   *     failed future (so a bad channel can't skip the continuation), and
   *   - a single thenTry (not thenValue+thenError) drops the reference FIRST,
   *     before any branch/telemetry/drain that could throw, so it can neither
   *     be skipped nor run twice.
   * Dropping first also matters for ordering: the drain below must observe the
   * budget already credited, which only happens once this reference is gone.
   */
  folly::makeSemiFutureWith([&] {
    return peer.sendPreSerializedSetKvStoreKeyVals(
        serializedBuf, protocolId, preCompressed);
  })
      .via(evb_->getEvb())
      .thenTry(
          [this,
           state = floodCallbackState_,
           peerName = peer.nodeName,
           startTime,
           charge = std::move(charge)](folly::Try<folly::Unit>&& t) mutable {
            /*
             * The charge pointer is the single source of truth for whether
             * this send participates in byte accounting; latch it before the
             * reset below drops it.
             */
            const bool accounted = charge != nullptr;

            if (!state->alive.load(std::memory_order_relaxed)) {
              charge.reset();
              return;
            }

            if (accounted) {
              /* Drop this send's reference first, exactly once. */
              charge.reset();
              if (areaOutstandingFloodRpcs_ > 0) {
                --areaOutstandingFloodRpcs_;
              }
            }

            if (t.hasException()) {
              /*
               * processThriftFailure transitions the peer to IDLE and it will
               * re-sync, which reconciles its state; the area-level
               * pendingFloodKeys_ is shared, so it is left intact for other
               * peers.
               */
              processThriftFailure(
                  peerName,
                  Constants::kTypeFloodPub.toString(),
                  fmt::format(
                      "FLOOD_PUB failure with {}, {}",
                      peerName,
                      t.exception().what()),
                  startTime,
                  detail::isTimeoutException(t.exception()));
            } else {
              const auto timeDelta =
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      std::chrono::steady_clock::now() - startTime);
              fb303::fbData->addStatValue(
                  fmt::format(
                      "kvstore.thrift.num_{}_success",
                      Constants::kTypeFloodPub.toString()),
                  1,
                  fb303::COUNT);
              fb303::fbData->addStatValue(
                  fmt::format(
                      "kvstore.thrift.{}_duration_ms",
                      Constants::kTypeFloodPub.toString()),
                  timeDelta.count(),
                  fb303::AVG);
            }

            if (accounted) {
              /*
               * Freed budget may unblock deferred peers. Done last, after
               * accounting is settled, so a throw here cannot skip the release
               * above.
               */
              drainPendingFloods();
            }
          });
}

template <class ClientType>
thrift::KeySetParams
KvStoreDb<ClientType>::buildCoalescedFloodParams(bool isFabricExternal) {
  /*
   * Re-derive current values from KvStore so we flood the latest state, not the
   * (possibly superseded) values queued while budget was exhausted. Keys no
   * longer present (expired/deleted) are dropped; the peer expires them via
   * ttl. Fabric-external peers do not receive fabric adj/prefix keys (mirrors
   * makeFabricParam).
   */
  thrift::KeySetParams params;
  for (auto const& key : pendingFloodKeys_) {
    if (isFabricExternal &&
        (kvParams_.fabricConfig->isFabricAdjKey(key) ||
         kvParams_.fabricConfig->isFabricPrefixKey(key))) {
      continue;
    }
    auto kvIt = kvStore_.find(key);
    if (kvIt != kvStore_.end()) {
      params.keyVals()->insert({key, kvIt->second});
    }
  }
  if (!params.keyVals()->empty()) {
    params.nodeIds() = std::vector<std::string>{kvParams_.nodeId};
    params.timestamp_ms() = getUnixTimeStampMs();
    params.senderId() = kvParams_.nodeId;
  }
  return params;
}

template <class ClientType>
void
KvStoreDb<ClientType>::armFloodDrainTimer() {
  /*
   * Deadline, not debounce: if the timer is already armed, leave it alone.
   * Re-arming on every deferral is what would push the tick out indefinitely
   * under sustained backpressure and starve the wedge check.
   *
   * Only reachable with enable_flood_pub_pre_compression on (the deferral path
   * is gated on it), which is the same condition floodDrainTimer_ is created
   * under.
   */
  if (floodDrainTimer_->isScheduled()) {
    return;
  }
  /*
   * Fire when the pending set is old enough for reconcileAndDrainPendingFloods
   * to judge it wedged. Measured from pendingFloodSince_ rather than from now,
   * so re-arming after a partial wait does not restart the full threshold. A
   * zero timeout is fine and self-correcting: it fires on the next loop
   * iteration, by which point the elapsed check has strictly passed.
   */
  auto timeout = kvParams_.floodDrainReconcileThreshold;
  if (pendingFloodSince_) {
    const auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::steady_clock::now() - *pendingFloodSince_);
    timeout = std::max(std::chrono::milliseconds{0}, timeout - elapsed);
  }
  floodDrainTimer_->scheduleTimeout(timeout);
}

template <class ClientType>
void
KvStoreDb<ClientType>::reconcileAndDrainPendingFloods() {
  if (pendingFloodKeys_.empty()) {
    return;
  }
  /*
   * Wedge detection: if the area is at/over budget and pending keys have been
   * stuck past the reconcile threshold, a flood-RPC completion was lost and
   * leaked the byte budget (a legitimately in-flight RPC resolves within
   * kServiceProcTimeout, far below the threshold). Reset the leaked accounting
   * so flooding can resume. Measured on steady_clock so a clock step can
   * neither fire this early (while RPCs are still in flight) nor defer it.
   *
   * If any FloodByteCharge is somehow still alive when this fires, its later
   * destructor credits bytes against an already-zeroed counter; the saturating
   * subtract in releaseFloodBytes absorbs that as a harmless under-count.
   */
  if (areaOutstandingFloodBytes_ >= kvParams_.floodMemBudgetBytes &&
      pendingFloodSince_ &&
      (std::chrono::steady_clock::now() - *pendingFloodSince_) >
          kvParams_.floodDrainReconcileThreshold) {
    areaOutstandingFloodBytes_ = 0;
    areaOutstandingFloodRpcs_ = 0;
    /*
     * Restart the threshold from the reconcile point, not the original
     * deferral. Without this, a drain that does not clear the pending set
     * (new floods pushed the area back over budget) leaves an already-expired
     * pendingFloodSince_ behind, so armFloodDrainTimer computes zero remaining
     * time and the next tick re-reconciles immediately -- zeroing accounting
     * for RPCs that are legitimately in flight, in a tight loop.
     */
    pendingFloodSince_ = std::chrono::steady_clock::now();
    addFloodStat("kvstore.flood.stuck_reconciled", 1, fb303::COUNT);
  }
  drainPendingFloods();
}

template <class ClientType>
void
KvStoreDb<ClientType>::drainPendingFloods() {
  /*
   * All-or-nothing: only drain when below budget, then flood the area-level
   * pending set to every peer without re-checking mid-loop (so, as in
   * floodPublication, the drain's own buffers may push the total over budget),
   * and clear it once.
   */
  if (areaOutstandingFloodBytes_ >= kvParams_.floodMemBudgetBytes) {
    return;
  }
  if (pendingFloodKeys_.empty()) {
    return;
  }

  /*
   * Re-derive the coalesced params at most twice -- the full set for
   * non-fabric-external peers and the fabric-filtered set for fabric-external
   * peers -- and serialize (+ pre-compress) once per (protocol, fabric),
   * sharing the buffer across peers. Same "serialize/compress once, flood to
   * many" optimization as the immediate flood path.
   */
  std::optional<thrift::KeySetParams> fullParams;
  std::optional<thrift::KeySetParams> fabricParams;
  using FloodCacheKey = std::pair<uint16_t, bool>;
  folly::F14NodeMap<FloodCacheKey, FloodBuffer> floodBuffers;

  for (auto& [peerName, peer] : thriftPeers_) {
    /*
     * A peer that has not finished initial sync is reconciled by the
     * pendingKeysDuringInitialization / full-sync path; skip it here.
     */
    if (*peer.peerSpec.state() != thrift::KvStorePeerState::INITIALIZED) {
      continue;
    }
    const bool isFabricExternal = kvParams_.fabricConfig.has_value() &&
        !kvParams_.fabricConfig->isFabric(peerName);
    std::optional<thrift::KeySetParams>& params =
        isFabricExternal ? fabricParams : fullParams;
    if (!params) {
      params = buildCoalescedFloodParams(isFabricExternal);
    }
    if (params->keyVals()->empty()) {
      continue;
    }
    const uint16_t protocolType = getProtocolType(peer);
    FloodCacheKey cacheKey{protocolType, isFabricExternal};
    auto bufferIt = floodBuffers.find(cacheKey);
    if (bufferIt == floodBuffers.end()) {
      bufferIt =
          floodBuffers
              .try_emplace(cacheKey, makeFloodBuffer(protocolType, *params))
              .first;
    }
    floodSerializedRequestToPeer(
        peer, bufferIt->second, protocolType, params->keyVals()->size());
  }

  /*
   * End of a backpressure episode (pending goes non-empty -> empty); paired
   * with backpressure_engaged so equal counts => every episode was resolved.
   *
   * "Resolved" deliberately also covers the nothing-left-to-flood case: the
   * loop above skips a peer that is not INITIALIZED, and skips entirely when
   * every deferred key has since expired or been deleted so the re-derived
   * params are empty. Those episodes end without an RPC, and the pending set
   * is still cleared -- holding the keys would mean re-deriving an empty set
   * forever. So read the pair as "every episode ended", not "every episode
   * flooded"; kvstore.thrift.num_flood_pub is what says an RPC went out.
   */
  addFloodStat("kvstore.flood.backpressure_resolved", 1, fb303::COUNT);
  /*
   * Size of the coalesced set this drain flushed, i.e. DISTINCT keys, against
   * num_deferred_keys which counts every deferred occurrence including repeats
   * of the same key. num_deferred_keys.sum / num_coalesced_keys.sum is the
   * coalescing ratio: >> 1 means deferral collapsed repeated updates into one
   * flood, ~1 means it bought nothing.
   *
   * Deliberately NOT a per-flush event counter: that would be emitted here
   * exactly once per drain, identical to backpressure_resolved above, and so
   * carry no information beyond it.
   */
  addFloodStat(
      "kvstore.flood.num_coalesced_keys", pendingFloodKeys_.size(), fb303::SUM);
  pendingFloodKeys_.clear();
  pendingFloodSince_.reset();
  /*
   * Nothing left to back off for. Cancelling here means the timer is armed
   * only while an episode is actually open, instead of ticking on against an
   * empty pending set.
   */
  floodDrainTimer_->cancelTimeout();

  /*
   * The deferred keys are now flooded: record the true recv->advertise latency
   * measured from the earliest deferred publication, so the metric reflects the
   * backpressure wait rather than under-reporting it.
   */
  if (pendingFloodOldestRecvTsMs_) {
    recordRecvToAdvertiseLatencyMs(
        getUnixTimeStampMs() - *pendingFloodOldestRecvTsMs_);
    pendingFloodOldestRecvTsMs_.reset();
  }
}

template <class ClientType>
std::unique_ptr<thrift::KeySetParams>
KvStoreDb<ClientType>::makeFabricParam(
    const thrift::Publication& publication, const std::string& senderId) const {
  std::unique_ptr<thrift::KeySetParams> params =
      std::make_unique<thrift::KeySetParams>();
  for (const auto& [key, val] : *publication.keyVals()) {
    if (kvParams_.fabricConfig->isFabricAdjKey(key) ||
        kvParams_.fabricConfig->isFabricPrefixKey(key) ||
        kvParams_.fabricConfig->isFabricDrainStatusKey(key)) {
      continue;
    }
    params->keyVals()->insert({key, val});
  }
  params->nodeIds().copy_from(publication.nodeIds());
  params->timestamp_ms() = getUnixTimeStampMs();
  params->senderId() = senderId;
  return params;
}

template <class ClientType>
void
KvStoreDb<ClientType>::processPublicationForSelfOriginatedKey(
    thrift::Publication const& publication) {
  // direct return to avoid performance issue
  if (selfOriginatedKeyVals_.empty()) {
    return;
  }

  /*
   * go through received publications to refresh self-originated key-vals if
   * necessary
   */
  for (auto const& [key, rcvdValue] : *publication.keyVals()) {
    if (!rcvdValue.value().has_value()) {
      // ignore TTL update
      continue;
    }

    // update local self-originated key-vals
    auto it = selfOriginatedKeyVals_.find(key);
    if (it == selfOriginatedKeyVals_.end()) {
      // skip processing since it is none of our interest
      continue;
    }

    /*
     * 3 cases to process for version comparison
     *
     * case-1: currValue > rcvdValue
     * case-2: currValue < rcvdValue
     * case-3: currValue == rcvdValue
     */
    auto& currValue = it->second.value;
    const auto& currVersion = *currValue.version();
    const auto& rcvdVersion = *rcvdValue.version();
    bool shouldOverride{false};

    if (currVersion > rcvdVersion) {
      // case-1: ignore rcvdValue since it is "older" than local keys.
      continue;
    } else if (currVersion < rcvdVersion) {
      // case-2: rcvdValue has higher version, MUST override.
      shouldOverride = true;
    } else {
      /*
       * case-3: currValue has the SAME version as rcvdValue,
       * conditionally override.
       * NOTE: similar operation in persistSelfOriginatedKey()
       * for key overriding.
       */
      if (*rcvdValue.originatorId() != kvParams_.nodeId or
          *currValue.value() != *rcvdValue.value()) {
        shouldOverride = true;
      }
    }

    /*
     * NOTE: local KvStoreDb needs to override and re-advertise, including:
     *  - bump up version;
     *  - reset ttlVersion;
     *  - override originatorId(do nothing since it is up-to-date);
     *  - override value(do nothing since it is up-to-date);
     *  - honor the ttl from local value;
     */
    if (shouldOverride) {
      currValue.ttlVersion() = 0;
      currValue.version() = *rcvdValue.version() + 1;
      keysToAdvertise_.insert(key);

      XLOGF(
          INFO,
          "{}Override version for [key: {}, v: {}, originatorId: {}]",
          AreaTag(),
          key,
          *rcvdValue.version(),
          *currValue.originatorId());
    } else {
      /*
       * update local ttlVersion if received higher ttlVersion.
       * NOTE: ttlVersion will be bumped up before ttl update.
       * It works fine to just update to latest ttlVersion, instead of +1.
       */
      if (*currValue.ttlVersion() < *rcvdValue.ttlVersion()) {
        currValue.ttlVersion() = *rcvdValue.ttlVersion();
        scheduleTtlUpdates(key, true /* advertiseImmediately*/);
      }
    }
  }

  // NOTE: use throttling to NOT block publication flooding.
  advertiseSelfOriginatedKeysThrottled_->operator()();

  // TODO: when native key subscription is supported. Handle callback here.
}

template <class ClientType>
thrift::KvStoreMergeResult
KvStoreDb<ClientType>::mergePublication(
    thrift::Publication const& rcvdPublication,
    bool isSelfOriginatedUpdate,
    std::optional<std::string> senderId) {
  // keyVals is NOT an optional field. Use & to avoid copy.
  const auto& keyVals = *rcvdPublication.keyVals();
  const auto tobeUpdatedKeys = rcvdPublication.tobeUpdatedKeys();
  const auto nodeIds = rcvdPublication.nodeIds();

  thrift::PerfEvents perfEvents;
  if (rcvdPublication.perfEvents().has_value()) {
    perfEvents = *rcvdPublication.perfEvents();
  }

  /*
   * [Loop Prevention]
   *
   * KvStoreDb will add itself to the "visited" path to prevent looping.
   *
   */
  if (nodeIds.has_value() and
      std::find(nodeIds->cbegin(), nodeIds->cend(), kvParams_.nodeId) !=
          nodeIds->cend()) {
    fb303::fbData->addStatValue("kvstore.looped_publications", 1, fb303::COUNT);
    thrift::KvStoreMergeResult result;
    for (const auto& [key, _] : keyVals) {
      result.noMergeKeyVals()->emplace(
          std::make_pair(key, thrift::KvStoreNoMergeReason::LOOP_DETECTED));
    }
    return result;
  }

  if (!isSelfOriginatedUpdate) {
    /*
     * NOTE: received* counters are ONLY used for publication received
     * remotely. Update/publication for self-originated keys will be excluded.
     */
    fb303::fbData->addStatValue(
        "kvstore.received_publications", 1, fb303::COUNT);
    fb303::fbData->addStatValue(
        "kvstore.received_publications." + area_, 1, fb303::COUNT);
    fb303::fbData->addStatValue(
        "kvstore.received_key_vals", keyVals.size(), fb303::SUM);
    fb303::fbData->addStatValue(
        "kvstore.received_key_vals." + area_, keyVals.size(), fb303::SUM);

    addPerfEvent(perfEvents, kvParams_.nodeId, "RECV_PUB");
  }

  /*
   * [3-way Sync]
   *
   * https://openr.readthedocs.io/Protocol_Guide/KvStore.html#finalized-full-sync-part-of-3-way-sync
   *
   * Prepare keys to send back to sender if both conditions are met:
   *  1) senderId is non-empty. This happens ONLY during full-sync.
   *  2) received publication(from peer) has non-empty `tobeUpdatedKeys`.
   *     This will happen with two cases:
   *
   *     i) peer does NOT have this key
   *     ii) peer's version is lower.
   */
  folly::F14FastSet<std::string> keysToSendBack{};
  if (senderId.has_value()) {
    XLOGF(
        DBG3,
        "{}Received publication from {} with: {} keyVals, {} tobeUpdatedKeys",
        AreaTag(),
        senderId.value(),
        keyVals.size(),
        tobeUpdatedKeys.has_value() ? tobeUpdatedKeys->size() : 0);

    // retrieve keys from peer's request
    if (tobeUpdatedKeys.has_value()) {
      for (const auto& key : *tobeUpdatedKeys) {
        keysToSendBack.insert(key);
      }
    }

    // merge with pending keys due to peer NOT in INITIALIZED state
    auto peerIt = thriftPeers_.find(senderId.value());
    if (peerIt != thriftPeers_.end()) {
      keysToSendBack.insert(
          peerIt->second.pendingKeysDuringInitialization.begin(),
          peerIt->second.pendingKeysDuringInitialization.end());
      peerIt->second.pendingKeysDuringInitialization.clear();
    }
  }

  /*
   * ATTN: This can happen when KvStore is emitting expired-key updates
   *
   * When KvStore is emitting expiredKeys, expiredKeys will NOT be flooded as
   * delta to peers to prevent endless bouncing back of key add/expiration.
   */
  if (keyVals.empty() && keysToSendBack.empty()) {
    thrift::KvStoreMergeResult result;
    return result;
  }

  /*
   * [Merge with Local Store]
   *
   *  - `rcvdPublication.keyVals` will be merged with local kvStore_
   *  - delta will be generated with the form of `thrift::Publication`
   *  - delta will be flooded to peers
   *
   * ATTN: sender is used for version inconsistency detection.
   */
  auto sender = senderId.has_value()
      ? senderId
      : (nodeIds.has_value() ? std::optional(nodeIds->back()) : std::nullopt);

  const auto result =
      mergeKeyValues(kvStore_, keyVals, kvParams_.filters, sender);
  const auto& mergedKeyVals = *result.keyVals();

  if (!isSelfOriginatedUpdate) {
    addPerfEvent(perfEvents, kvParams_.nodeId, "KVSTORE_MERGED");
  }

  if (*result.inconsistencyDetetectedWithOriginator()) {
    /*
     * inconsistency detected: Received a TTL update from originator
     * but key version are mismatched
     * Transition to IDLE to resync
     */
    auto it = thriftPeers_.find(sender.value());
    if (it != thriftPeers_.end()) {
      disconnectPeer(it->second, KvStorePeerEvent::INCONSISTENCY_DETECTED);
      fb303::fbData->addStatValue(
          "kvstore.num_conflict_version_key", 1, fb303::COUNT);
      return result;
    }
  }

  /*
   * Prepare thrift::Publication structure with updated key-value pairs
   */
  thrift::Publication deltaPublication;
  deltaPublication.keyVals() = std::move(mergedKeyVals);
  deltaPublication.area() = area_;
  if (!perfEvents.events()->empty()) {
    deltaPublication.perfEvents() = std::move(perfEvents);
  }

  const size_t kvUpdateCnt = deltaPublication.keyVals()->size();
  fb303::fbData->addStatValue(
      "kvstore.updated_key_vals", kvUpdateCnt, fb303::SUM);
  fb303::fbData->addStatValue(
      "kvstore.updated_key_vals." + area_, kvUpdateCnt, fb303::SUM);
  if (kvUpdateCnt) {
    fb303::fbData->addStatValue(
        "kvstore.last_update", getUnixTimeStampMs(), fb303::AVG);
  }

  /*
   * Populate nodeIds. ATTN: nodeId of itself will be appended later
   * inside `floodPublication`
   */
  if (nodeIds.has_value()) {
    deltaPublication.nodeIds().copy_from(rcvdPublication.nodeIds());
  }

  // Update ttl values of keys
  updateTtlCountdownQueue(deltaPublication, isSelfOriginatedUpdate);

  if (!deltaPublication.keyVals()->empty()) {
    // Flood change to all of our neighbors/subscribers
    floodPublication(std::move(deltaPublication));
  } else {
    // Keep track of received publications which din't update any field
    fb303::fbData->addStatValue(
        "kvstore.received_redundant_publications", 1, fb303::COUNT);
  }

  /*
   * response to senderId with tobeUpdatedKeys + Vals
   * (last step in 3-way full-sync)
   */
  if (!keysToSendBack.empty()) {
    finalizeFullSync(keysToSendBack, senderId.value());
  }

  return result;
}

template <class ClientType>
void
KvStoreDb<ClientType>::logSyncEvent(
    const std::string& peerNodeName,
    const std::chrono::milliseconds syncDuration) {
  LogSample sample{};

  sample.addString("area", AreaTag());
  sample.addString("event", "KVSTORE_FULL_SYNC");
  sample.addString("node_name", kvParams_.nodeId);
  sample.addString("neighbor", peerNodeName);
  sample.addInt("duration_ms", syncDuration.count());

  kvParams_.logSampleQueue.push(std::move(sample));
}

template <class ClientType>
void
KvStoreDb<ClientType>::logKvEvent(
    const std::string& event, const std::string& key) {
  LogSample sample{};

  sample.addString("area", AreaTag());
  sample.addString("event", event);
  sample.addString("node_name", kvParams_.nodeId);
  sample.addString("key", key);

  kvParams_.logSampleQueue.push(std::move(sample));
}

/* Coroutines */
#if FOLLY_HAS_COROUTINES
template <class ClientType>
folly::coro::movable_task<std::unique_ptr<std::vector<thrift::Publication>>>
KvStore<ClientType>::co_dumpKvStoreKeysImpl(
    thrift::KeyDumpParams keyDumpParams, std::set<std::string> selectAreas) {
  auto result = dumpKvStoreKeysImpl(std::move(keyDumpParams), selectAreas);
  co_return result;
}

template <class ClientType>
folly::coro::movable_task<std::unique_ptr<std::vector<thrift::Publication>>>
KvStore<ClientType>::co_dumpKvStoreKeys(
    thrift::KeyDumpParams keyDumpParams, std::set<std::string> selectAreas) {
  auto result = co_await co_withExecutor(
      getEvb(), co_dumpKvStoreKeysImpl(std::move(keyDumpParams), selectAreas));
  co_return result;
}

#endif // FOLLY_HAS_COROUTINES
} // namespace openr
