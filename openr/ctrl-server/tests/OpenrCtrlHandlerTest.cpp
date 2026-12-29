/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <fb303/ServiceData.h>
#include <folly/ScopeGuard.h>
#include <folly/SocketAddress.h>
#include <folly/container/F14Map.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/FutureUtil.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <folly/synchronization/Baton.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/TrustedServerException.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>
#include <thrift/lib/cpp2/server/Cpp2ConnContext.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

#include <openr/common/Constants.h>
#include <openr/common/MainUtil.h>
#include <openr/common/Types.h>
#include <openr/common/Util.h>
#include <openr/config-store/PersistentStore.h>
#include <openr/config/Config.h>
#include <openr/ctrl-server/OpenrCtrlHandler.h>
#include <openr/decision/Decision.h>
#include <openr/fib/Fib.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/kvstore/KvStoreWrapper.h>
#include <openr/link-monitor/LinkMonitor.h>
#include <openr/messaging/Queue.h>
#include <openr/messaging/ReplicateQueue.h>
#include <openr/prefix-manager/PrefixManager.h>
#include <openr/tests/mocks/NetlinkEventsInjector.h>
#include <openr/tests/utils/Utils.h>

using namespace openr;

namespace {
AreaId const kSpineAreaId("spine");
AreaId const kPlaneAreaId("plane");
AreaId const kPodAreaId("pod");

std::set<std::string> const kSpineOnlySet = {kSpineAreaId};
constexpr std::chrono::seconds kKvStorePublicationTimeout{5};

/**
 * Keep LinkMonitor's initial adjacency publication outside each test lifetime.
 * Ctrl-handler tests assert only the KvStore state they explicitly create.
 */
constexpr std::chrono::seconds kCtrlHandlerTestAdjacencyHoldTime{3600};

using OpenrCtrlClient = apache::thrift::Client<openr::thrift::OpenrCtrlCpp>;
} // namespace

class OpenrCtrlFixture : public ::testing::Test {
 public:
  void
  SetUp() override {
    // create config
    std::vector<openr::thrift::AreaConfig> areaConfig;
    for (auto id : {kSpineAreaId, kPlaneAreaId, kPodAreaId}) {
      thrift::AreaConfig area;
      area.area_id() = id;
      area.include_interface_regexes() = {"po.*"};
      area.neighbor_regexes() = {".*"};
      areaConfig.emplace_back(std::move(area));
    }
    auto tConfig =
        getBasicOpenrConfig(nodeName_, areaConfig, true /* enableV4 */);
    tConfig.adj_hold_time_s() = kCtrlHandlerTestAdjacencyHoldTime.count();
    customizeConfig(tConfig);

    config = std::make_shared<Config>(tConfig);

    // Create the PersistentStore and start fresh
    std::remove((*tConfig.persistent_config_store_path()).data());
    persistentStore = std::make_unique<PersistentStore>(config);
    persistentStoreThread_ = std::thread([&]() { persistentStore->run(); });

    // Create KvStore module
    kvStoreWrapper_ =
        std::make_unique<KvStoreWrapper<thrift::OpenrCtrlCppAsyncClient>>(
            config->getAreaIds(),
            config->toThriftKvStoreConfig(),
            std::nullopt,
            kvRequestQueue_.getReader());
    kvStoreWrapper_->run();

    // Create Dispatcher module
    dispatcher_ = std::make_shared<Dispatcher>(
        kvStoreWrapper_->getReader(), kvStorePublicationsQueue_);

    dispatcherThread_ = std::thread([this]() { dispatcher_->run(); });
    dispatcher_->waitUntilRunning();

    // Create Decision module
    decision = std::make_shared<Decision>(
        config,
        peerUpdatesQueue_.getReader(),
        kvStoreWrapper_->getReader(),
        staticRoutesUpdatesQueue_.getReader(),
        routeUpdatesQueue_,
        kvRequestQueue_);
    decisionThread_ = std::thread([&]() { decision->run(); });

    // Create Fib moduleKeySyncMultipleArea
    fib = std::make_shared<Fib>(
        config, routeUpdatesQueue_.getReader(), fibRouteUpdatesQueue_);
    fibThread_ = std::thread([&]() { fib->run(); });

    // Create PrefixManager module
    prefixManager = std::make_shared<PrefixManager>(
        staticRoutesUpdatesQueue_,
        kvRequestQueue_,
        prefixMgrInitializationEventsQueue_,
        dispatcher_->getReader({Constants::kPrefixDbMarker.toString()}),
        prefixUpdatesQueue_.getReader(),
        fibRouteUpdatesQueue_.getReader(),
        config);
    prefixManagerThread_ = std::thread([&]() { prefixManager->run(); });

    // create fakeNetlinkProtocolSocket
    nlSock_ = std::make_unique<fbnl::MockNetlinkProtocolSocket>(&evb_);

    // Create LinkMonitor
    linkMonitor = std::make_shared<LinkMonitor>(
        config,
        nlSock_.get(),
        persistentStore.get(),
        interfaceUpdatesQueue_,
        prefixUpdatesQueue_,
        peerUpdatesQueue_,
        logSampleQueue_,
        kvRequestQueue_,
        dispatcher_->getReader({"link-monitor"}),
        neighborUpdatesQueue_.getReader(),
        nlSock_->getReader());
    linkMonitorThread_ = std::thread([&]() { linkMonitor->run(); });

    // initialize OpenrCtrlHandler for testing usage
    handler_ = std::make_shared<OpenrCtrlHandler>(
        nodeName_,
        folly::F14FastSet<std::string>{},
        &ctrlEvb_,
        decision.get(),
        fib.get(),
        kvStoreWrapper_->getKvStore(),
        linkMonitor.get(),
        monitor.get(),
        persistentStore.get(),
        prefixManager.get(),
        nullptr,
        config,
        dispatcher_.get());
    ctrlEvbThread_ = std::thread([&]() { ctrlEvb_.run(); });
    ctrlEvb_.waitUntilRunning();
  }

  void
  TearDown() override {
    thriftClient_.reset();
    thriftServer_.reset();

    routeUpdatesQueue_.close();
    staticRoutesUpdatesQueue_.close();
    prefixMgrInitializationEventsQueue_.close();
    interfaceUpdatesQueue_.close();
    peerUpdatesQueue_.close();
    neighborUpdatesQueue_.close();
    prefixUpdatesQueue_.close();
    fibRouteUpdatesQueue_.close();
    kvRequestQueue_.close();
    logSampleQueue_.close();
    nlSock_->closeQueue();
    kvStoreWrapper_->closeQueue();
    kvStorePublicationsQueue_.close();

    // ATTN: stop handler first as it holds all ptrs
    handler_.reset();
    ctrlEvb_.stop();
    ctrlEvb_.waitUntilStopped();
    ctrlEvbThread_.join();

    linkMonitor->stop();
    linkMonitorThread_.join();

    persistentStore->stop();
    persistentStoreThread_.join();

    prefixManager->stop();
    prefixManagerThread_.join();

    nlSock_.reset();

    fib->stop();
    fibThread_.join();

    decision->stop();
    decisionThread_.join();

    dispatcher_->stop();
    dispatcherThread_.join();

    kvStoreWrapper_->stop();
    kvStoreWrapper_.reset();
  }

  thrift::PrefixEntry
  createPrefixEntry(const std::string& prefix, thrift::PrefixType prefixType) {
    thrift::PrefixEntry prefixEntry;
    *prefixEntry.prefix() = toIpPrefix(prefix);
    prefixEntry.type() = prefixType;
    return prefixEntry;
  }

  thrift::KeySetParams
  createKeySetParams(
      const thrift::KeyVals& keyVals, const std::string& nodeId = "") {
    thrift::KeySetParams setParams;
    setParams.keyVals() = keyVals;
    if (!nodeId.empty()) {
      setParams.nodeIds() = {nodeId};
    }
    return setParams;
  }

  // Fixtures override this to set config knobs before the modules start.
  virtual void
  customizeConfig(thrift::OpenrConfig& /* tConfig */) {}

  /*
   * A key update published after subscriber registration and before the
   * KvStore dump arrives on the stream. The snapshot does not carry it.
   */
  folly::coro::movable_task<void> checkUpdateBeforeDumpReachesStream();

  // KvStore stream subscribers on either path, whatever the knob.
  size_t
  numKvStoreSubscribers() {
    return handler_->getNumKvStorePublishers() +
        handler_->getNumKvStoreStreams();
  }

  OpenrCtrlClient&
  getOpenrCtrlClient() {
    if (!thriftServer_) {
      thriftServer_ =
          std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
              handler_, "::1", 0);
      thriftClient_ = thriftServer_->newClient<OpenrCtrlClient>();
    }
    return *thriftClient_;
  }

 protected:
  messaging::ReplicateQueue<DecisionRouteUpdate> routeUpdatesQueue_;
  messaging::ReplicateQueue<InterfaceDatabase> interfaceUpdatesQueue_;
  messaging::ReplicateQueue<PeerEvent> peerUpdatesQueue_;
  messaging::ReplicateQueue<NeighborInitEvent> neighborUpdatesQueue_;
  messaging::ReplicateQueue<PrefixEvent> prefixUpdatesQueue_;
  messaging::ReplicateQueue<DecisionRouteUpdate> staticRoutesUpdatesQueue_;
  messaging::ReplicateQueue<thrift::InitializationEvent>
      prefixMgrInitializationEventsQueue_;
  messaging::ReplicateQueue<DecisionRouteUpdate> fibRouteUpdatesQueue_;
  messaging::ReplicateQueue<KeyValueRequest> kvRequestQueue_;
  messaging::ReplicateQueue<LogSample> logSampleQueue_;
  DispatcherQueue kvStorePublicationsQueue_;

  folly::EventBase evb_;
  OpenrEventBase ctrlEvb_;

  std::thread decisionThread_;
  std::thread fibThread_;
  std::thread prefixManagerThread_;
  std::thread persistentStoreThread_;
  std::thread linkMonitorThread_;
  std::thread ctrlEvbThread_;
  std::thread dispatcherThread_;

  std::shared_ptr<Config> config;
  std::shared_ptr<Decision> decision;
  std::shared_ptr<Fib> fib;
  std::shared_ptr<PrefixManager> prefixManager;
  std::shared_ptr<PersistentStore> persistentStore;
  std::shared_ptr<LinkMonitor> linkMonitor;
  std::shared_ptr<Monitor> monitor;
  std::shared_ptr<Dispatcher> dispatcher_;

 public:
  const std::string nodeName_{"thanos@universe"};
  std::unique_ptr<fbnl::MockNetlinkProtocolSocket> nlSock_{nullptr};
  std::unique_ptr<KvStoreWrapper<thrift::OpenrCtrlCppAsyncClient>>
      kvStoreWrapper_{nullptr};
  std::shared_ptr<OpenrCtrlHandler> handler_{nullptr};
  std::unique_ptr<apache::thrift::ScopedServerInterfaceThread> thriftServer_;
  std::unique_ptr<OpenrCtrlClient> thriftClient_;
};

/*
 * KvStore stream tests that run on both paths: the parameter is
 * enable_ctrl_thrift_server_limits (false: KvStorePublisher, true: Open/R-owned
 * queues).
 */
class OpenrCtrlKvStoreStreamFixture : public OpenrCtrlFixture,
                                      public testing::WithParamInterface<bool> {
 protected:
  void
  customizeConfig(thrift::OpenrConfig& tConfig) override {
    tConfig.enable_ctrl_thrift_server_limits() = GetParam();
  }
};

INSTANTIATE_TEST_SUITE_P(
    KvStoreStreamPaths,
    OpenrCtrlKvStoreStreamFixture,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "Queue" : "Publisher";
    });

class OpenrCtrlFibStreamFixture : public OpenrCtrlFixture,
                                  public testing::WithParamInterface<bool> {
 protected:
  void
  customizeConfig(thrift::OpenrConfig& config) override {
    config.enable_ctrl_thrift_server_limits() = GetParam();
  }
};

INSTANTIATE_TEST_SUITE_P(
    FibStreamPaths, OpenrCtrlFibStreamFixture, testing::Bool());

CO_TEST_P(OpenrCtrlFibStreamFixture, SnapshotThenBothFibStreamsDeliverUpdates) {
  auto& client = getOpenrCtrlClient();
  auto normal = co_await client.co_subscribeAndGetFib();
  auto detail = co_await client.co_subscribeAndGetFibDetail();
  EXPECT_EQ(nodeName_, *normal.response.thisNodeName());
  EXPECT_EQ(nodeName_, *detail.response.thisNodeName());
  auto normalGen = std::move(normal.stream).toAsyncGenerator();
  auto detailGen = std::move(detail.stream).toAsyncGenerator();
  for (int32_t label : {42, 43}) {
    DecisionRouteUpdate update;
    update.mplsRoutesToDelete.insert(label);
    fibRouteUpdatesQueue_.push(std::move(update));
    auto delta = co_await folly::coro::timeout(
        normalGen.next(), kKvStorePublicationTimeout);
    auto detailedDelta = co_await folly::coro::timeout(
        detailGen.next(), kKvStorePublicationTimeout);
    CO_ASSERT_TRUE(delta.has_value());
    CO_ASSERT_TRUE(detailedDelta.has_value());
    EXPECT_EQ(std::vector<int32_t>{label}, *delta->mplsRoutesToDelete());
    EXPECT_EQ(
        std::vector<int32_t>{label}, *detailedDelta->mplsRoutesToDelete());
  }
}

class OpenrCtrlBoundedFibStreamFixture : public OpenrCtrlFixture {
 protected:
  void
  customizeConfig(thrift::OpenrConfig& config) override {
    config.enable_ctrl_thrift_server_limits() = true;
    config.enable_openr_queue_coalescing() = true;
  }
};

CO_TEST_F(
    OpenrCtrlBoundedFibStreamFixture, StalledHandlerFailsStreamsAndRecovers) {
  auto& client = getOpenrCtrlClient();
  auto normal = co_await client.co_subscribeAndGetFib();
  auto detail = co_await client.co_subscribeAndGetFibDetail();
  auto normalGen = std::move(normal.stream).toAsyncGenerator();
  auto detailGen = std::move(detail.stream).toAsyncGenerator();

  auto withStalledHandler =
      [&](auto produce) -> folly::coro::movable_task<void> {
    folly::Baton<> stalled, resume, finished;
    ctrlEvb_.getEvb()->runInEventBaseThread([&]() {
      stalled.post();
      resume.wait();
      finished.post();
    });
    stalled.wait();
    SCOPE_EXIT {
      resume.post();
      finished.wait();
    };
    co_await produce();
  };
  co_await withStalledHandler([&]() -> folly::coro::movable_task<void> {
    for (int32_t label : {40, 41, 42}) {
      DecisionRouteUpdate update;
      update.mplsRoutesToDelete.insert(label);
      fibRouteUpdatesQueue_.push(std::move(update));
    }
    co_return;
  });
  for (int32_t label : {40, 41, 42}) {
    auto delta = co_await folly::coro::timeout(
        normalGen.next(), kKvStorePublicationTimeout);
    auto detailedDelta = co_await folly::coro::timeout(
        detailGen.next(), kKvStorePublicationTimeout);
    CO_ASSERT_TRUE(delta.has_value());
    CO_ASSERT_TRUE(detailedDelta.has_value());
    EXPECT_EQ(std::vector<int32_t>{label}, *delta->mplsRoutesToDelete());
    EXPECT_EQ(
        std::vector<int32_t>{label}, *detailedDelta->mplsRoutesToDelete());
  }
  co_await withStalledHandler([&]() -> folly::coro::movable_task<void> {
    for (size_t i = 0; i < Constants::kFibStreamQueueMaxMessages + 2; ++i) {
      DecisionRouteUpdate update;
      update.mplsRoutesToDelete.insert(42);
      EXPECT_TRUE(fibRouteUpdatesQueue_.push(std::move(update)));
    }
    for (const auto& stats : fibRouteUpdatesQueue_.getReplicationStats()) {
      if (stats.queueId == "openrCtrl") {
        EXPECT_EQ(0, stats.size);
      }
    }
    CO_ASSERT_THROW(
        co_await folly::coro::timeout(
            client.co_subscribeAndGetFib(), kKvStorePublicationTimeout),
        apache::thrift::TApplicationException);
    CO_ASSERT_THROW(
        co_await folly::coro::timeout(
            client.co_subscribeAndGetFibDetail(), kKvStorePublicationTimeout),
        apache::thrift::TApplicationException);
  });

  auto normalError = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(normalGen.next(), kKvStorePublicationTimeout));
  auto detailError = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(detailGen.next(), kKvStorePublicationTimeout));
  CO_ASSERT_TRUE(normalError.hasException());
  CO_ASSERT_TRUE(detailError.hasException());
  EXPECT_NE(
      std::string::npos,
      normalError.exception().what().find(
          "FIB control-handler backlog exceeded"));
  EXPECT_NE(
      std::string::npos,
      detailError.exception().what().find(
          "FIB control-handler backlog exceeded"));

  auto recovered = co_await client.co_subscribeAndGetFib();
  auto recoveredGen = std::move(recovered.stream).toAsyncGenerator();
  for (int32_t label : {43, 44, 45}) {
    DecisionRouteUpdate update;
    update.mplsRoutesToDelete.insert(label);
    fibRouteUpdatesQueue_.push(std::move(update));
    auto delta = co_await folly::coro::timeout(
        recoveredGen.next(), kKvStorePublicationTimeout);
    CO_ASSERT_TRUE(delta.has_value());
    EXPECT_EQ(std::vector<int32_t>{label}, *delta->mplsRoutesToDelete());
  }
}

CO_TEST_F(OpenrCtrlFixture, GetMyNodeName) {
  std::string res;
  getOpenrCtrlClient().sync_getMyNodeName(res);
  EXPECT_EQ(nodeName_, res);
  co_return;
}

CO_TEST_F(OpenrCtrlFixture, GetKvStoreKeyValsCoro) {
  const std::string key{"coro-key"};
  const auto value = createThriftValue(1, nodeName_, std::string("value"));
  kvStoreWrapper_->setKey(kSpineAreaId, key, value);

  auto& client = getOpenrCtrlClient();

  /**
   * GCC 12 cannot lower braced temporary vector arguments across co_await.
   */
  const std::vector<std::string> filterKeys{key};
  auto publication =
      co_await client.co_getKvStoreKeyValsArea(filterKeys, kSpineAreaId);
  CO_ASSERT_EQ(1, publication.keyVals()->size());
  EXPECT_EQ(value, publication.keyVals()->at(key));

  const std::vector<std::string> emptyFilterKeys;
  CO_ASSERT_THROW(
      co_await client.co_getKvStoreKeyVals(emptyFilterKeys),
      apache::thrift::TApplicationException);
}

CO_TEST(OpenrCtrlHandlerTest, GetKvStoreHashFilteredAreaWithoutKvStore) {
  thrift::AreaConfig area;
  area.area_id() = kSpineAreaId;
  area.include_interface_regexes() = {"po.*"};
  area.neighbor_regexes() = {".*"};
  auto config = std::make_shared<Config>(getBasicOpenrConfig(
      "node-without-kvstore",
      std::vector<thrift::AreaConfig>{std::move(area)},
      true /* enableV4 */));
  OpenrEventBase ctrlEvb;
  auto handler = std::make_shared<OpenrCtrlHandler>(
      "node-without-kvstore",
      folly::F14FastSet<std::string>{},
      &ctrlEvb,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      config,
      nullptr);
  apache::thrift::ScopedServerInterfaceThread server(handler, "::1", 0);
  auto client = server.newClient<OpenrCtrlClient>();

  const thrift::KeyDumpParams filter;
  CO_ASSERT_THROW(
      co_await client->co_getKvStoreHashFilteredArea(filter, kSpineAreaId),
      thrift::KvStoreError);
}

CO_TEST_F(OpenrCtrlFixture, GetKvStoreHashFilteredRequiresSingleArea) {
  const thrift::KeyDumpParams filter;
  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_getKvStoreHashFiltered(filter),
      apache::thrift::TApplicationException);
}

CO_TEST_F(OpenrCtrlFixture, GetKvStoreKeyValsFilteredRequiresSingleArea) {
  const thrift::KeyDumpParams filter;
  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_getKvStoreKeyValsFiltered(filter),
      apache::thrift::TApplicationException);
}

CO_TEST(OpenrCtrlHandlerTest, KvStoreApisWithoutKvStore) {
  thrift::AreaConfig area;
  area.area_id() = kSpineAreaId;
  area.include_interface_regexes() = {"po.*"};
  area.neighbor_regexes() = {".*"};
  auto config = std::make_shared<Config>(getBasicOpenrConfig(
      "node-without-kvstore",
      std::vector<thrift::AreaConfig>{std::move(area)},
      true /* enableV4 */));
  OpenrEventBase ctrlEvb;
  auto handler = std::make_shared<OpenrCtrlHandler>(
      "node-without-kvstore",
      folly::F14FastSet<std::string>{},
      &ctrlEvb,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      nullptr,
      config,
      nullptr);
  apache::thrift::ScopedServerInterfaceThread server(handler, "::1", 0);
  auto client = server.newClient<OpenrCtrlClient>();

  const thrift::KeyDumpParams filter;
  CO_ASSERT_THROW(
      co_await client->co_getKvStoreKeyValsFiltered(filter),
      thrift::KvStoreError);
  CO_ASSERT_THROW(co_await client->co_getKvStorePeers(), thrift::KvStoreError);
  CO_ASSERT_THROW(
      co_await client->co_getKvStorePeersArea(kSpineAreaId),
      thrift::KvStoreError);
  CO_ASSERT_THROW(
      co_await client->co_subscribeAndGetAreaKvStores(filter, kSpineOnlySet),
      apache::thrift::TApplicationException);
}

CO_TEST_F(OpenrCtrlFixture, GetKvStorePeersRequiresSingleArea) {
  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_getKvStorePeers(),
      apache::thrift::TApplicationException);
}

CO_TEST_F(OpenrCtrlFixture, SingleAreaCompatibilityCounter) {
  const auto counterKey =
      std::string{Constants::kGetSingleAreaCounter} + ".count";
  const auto counterBefore =
      facebook::fb303::fbData->getCounterIfExists(counterKey).value_or(0);
  const thrift::KeyDumpParams filter;

  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_getKvStoreKeyValsFiltered(filter),
      apache::thrift::TApplicationException);
  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_getKvStorePeers(),
      apache::thrift::TApplicationException);

  EXPECT_EQ(counterBefore + 2, facebook::fb303::fbData->getCounter(counterKey));
}

TEST_F(OpenrCtrlFixture, InitializationApis) {
  // Add KVSTORE_SYNCED event into fb303. Initialization not converged yet.
  logInitializationEvent(
      "KvStore", thrift::InitializationEvent::KVSTORE_SYNCED);
  EXPECT_FALSE(handler_->initializationConverged());
  EXPECT_THROW(handler_->getInitializationDurationMs(), std::invalid_argument);
  std::map<thrift::InitializationEvent, int64_t> events;
  handler_->getInitializationEvents(events);
  EXPECT_EQ(events.count(thrift::InitializationEvent::KVSTORE_SYNCED), 1);

  // Add INITIALIZED event into fb303. Initialization converged.
  logInitializationEvent(
      "PrefixManager", thrift::InitializationEvent::INITIALIZED);
  EXPECT_TRUE(handler_->initializationConverged());
  EXPECT_GE(handler_->getInitializationDurationMs(), 0);
  handler_->getInitializationEvents(events);
  EXPECT_EQ(events.count(thrift::InitializationEvent::INITIALIZED), 1);
}

TEST_F(OpenrCtrlFixture, PrefixManagerApis) {
  {
    std::vector<thrift::PrefixEntry> prefixes{
        createPrefixEntry("10.0.0.0/8", thrift::PrefixType::LOOPBACK),
        createPrefixEntry("11.0.0.0/8", thrift::PrefixType::LOOPBACK),
        createPrefixEntry("20.0.0.0/8", thrift::PrefixType::BGP),
        createPrefixEntry("21.0.0.0/8", thrift::PrefixType::BGP),
    };
    handler_
        ->semifuture_advertisePrefixes(
            std::make_unique<std::vector<thrift::PrefixEntry>>(
                std::move(prefixes)))
        .get();
  }

  {
    std::vector<thrift::PrefixEntry> prefixes{
        createPrefixEntry("21.0.0.0/8", thrift::PrefixType::BGP),
    };
    handler_
        ->semifuture_withdrawPrefixes(
            std::make_unique<std::vector<thrift::PrefixEntry>>(
                std::move(prefixes)))
        .get();
    handler_->semifuture_withdrawPrefixesByType(thrift::PrefixType::LOOPBACK);
  }

  {
    std::vector<thrift::PrefixEntry> prefixes{
        createPrefixEntry("23.0.0.0/8", thrift::PrefixType::BGP),
    };
    handler_->semifuture_syncPrefixesByType(
        thrift::PrefixType::BGP,
        std::make_unique<std::vector<thrift::PrefixEntry>>(
            std::move(prefixes)));
  }

  {
    const std::vector<thrift::PrefixEntry> exp{
        createPrefixEntry("23.0.0.0/8", thrift::PrefixType::BGP),
    };
    auto res = handler_->semifuture_getPrefixes().get();
    EXPECT_EQ(exp, *res);
  }

  {
    auto res =
        handler_->semifuture_getPrefixesByType(thrift::PrefixType::LOOPBACK)
            .get();
    EXPECT_EQ(0, res->size());
  }

  {
    auto routes = handler_->semifuture_getAdvertisedRoutes().get();
    EXPECT_EQ(1, routes->size());
  }
}

CO_TEST_F(OpenrCtrlFixture, StaticRouteApis) {
  auto& client = getOpenrCtrlClient();

  // This config originates no prefixes, so PrefixManager publishes nothing.
  auto published = co_await client.co_getPrefixMgrPublishedStaticRoutes();
  EXPECT_EQ(0, published.size());

  const auto prefix = toIpPrefix("10.1.0.0/16");
  DecisionRouteUpdate update;
  update.addRouteToUpdate(RibUnicastEntry(
      toIPNetwork(prefix), {createNextHop(toBinaryAddress("fe80::1"))}));
  staticRoutesUpdatesQueue_.push(std::move(update));

  // Decision applies the update asynchronously.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(5);
  auto routes = co_await client.co_getDecisionStaticRoutes();
  while (routes.empty() && std::chrono::steady_clock::now() < deadline) {
    std::this_thread::yield();
    routes = co_await client.co_getDecisionStaticRoutes();
  }
  CO_ASSERT_EQ(1, routes.size());
  EXPECT_EQ(prefix, *routes.at(0).unicastRoute()->dest());
  EXPECT_EQ(1, routes.at(0).unicastRoute()->nextHops()->size());
}

TEST_F(OpenrCtrlFixture, RouteApis) {
  {
    auto db = handler_->semifuture_getRouteDb().get();
    EXPECT_EQ(nodeName_, *db->thisNodeName());
    EXPECT_EQ(0, db->unicastRoutes()->size());
    EXPECT_EQ(0, db->mplsRoutes()->size());
  }

  {
    auto db = handler_
                  ->semifuture_getRouteDbComputed(
                      std::make_unique<std::string>(nodeName_))
                  .get();
    EXPECT_EQ(nodeName_, *db->thisNodeName());
    EXPECT_EQ(0, db->unicastRoutes()->size());
    EXPECT_EQ(0, db->mplsRoutes()->size());
  }

  {
    const std::string testNode("avengers@universe");
    auto db = handler_
                  ->semifuture_getRouteDbComputed(
                      std::make_unique<std::string>(testNode))
                  .get();
    EXPECT_EQ(testNode, *db->thisNodeName());
    EXPECT_EQ(0, db->unicastRoutes()->size());
    EXPECT_EQ(0, db->mplsRoutes()->size());
  }

  {
    const std::vector<std::string> prefixes{"10.46.2.0", "10.46.2.0/24"};
    auto res = handler_
                   ->semifuture_getUnicastRoutesFiltered(
                       std::make_unique<std::vector<std::string>>(prefixes))
                   .get();
    EXPECT_EQ(0, res->size());
  }

  {
    auto res = handler_->semifuture_getUnicastRoutes().get();
    EXPECT_EQ(0, res->size());
  }
  {
    const std::vector<std::int32_t> labels{1, 2};
    auto res = handler_
                   ->semifuture_getMplsRoutesFiltered(
                       std::make_unique<std::vector<std::int32_t>>(labels))
                   .get();
    EXPECT_EQ(0, res->size());
  }
  {
    auto res = handler_->semifuture_getMplsRoutes().get();
    EXPECT_EQ(0, res->size());
  }
}

TEST_F(OpenrCtrlFixture, PerfApis) {
  auto db = handler_->semifuture_getPerfDb().get();
  EXPECT_EQ(nodeName_, *db->thisNodeName());
}

TEST_F(OpenrCtrlFixture, DrainStateApis) {
  auto state =
      handler_
          ->semifuture_getDrainState(std::make_unique<std::string>(nodeName_))
          .get();
  ASSERT_TRUE(state->drain_state());
  EXPECT_EQ(thrift::DrainState::UNDRAINED, *state->drain_state());
  ASSERT_FALSE(state->drained_interfaces());
}

CO_TEST_F(OpenrCtrlFixture, ComputedAdjacenciesForwardAreaFilterAndBidir) {
  constexpr int32_t kMetric{10};
  constexpr int32_t kAdjLabel{0};
  constexpr int32_t kNodeLabel{0};
  constexpr int32_t kLinkMetricIncrement{37};
  constexpr int64_t kVersion{1};
  constexpr size_t kNodesPerArea{2};
  const std::string peerName{"computed-peer"};
  const std::string missingPeerName{"missing-peer"};
  const std::string localIfName{"local/peer"};
  const std::string peerIfName{"peer/local"};
  auto forwardAdj = createAdjacency(
      peerName,
      localIfName,
      peerIfName,
      "fe80::2",
      "192.0.2.2",
      kMetric,
      kAdjLabel);
  forwardAdj.linkMetricIncrementVal() = kLinkMetricIncrement;
  auto reverseAdj = createAdjacency(
      nodeName_,
      peerIfName,
      localIfName,
      "fe80::1",
      "192.0.2.1",
      kMetric,
      kAdjLabel);
  reverseAdj.isOverloaded() = true;
  const auto partialAdj = createAdjacency(
      missingPeerName,
      "local/missing",
      "missing/local",
      "fe80::3",
      "192.0.2.3",
      kMetric,
      kAdjLabel);
  const auto rawLocalDb = createAdjDb(
      nodeName_, {forwardAdj, partialAdj}, kNodeLabel, false, kSpineAreaId);
  const auto peerDb =
      createAdjDb(peerName, {reverseAdj}, kNodeLabel, false, kSpineAreaId);
  auto planeLocalDb = rawLocalDb;
  planeLocalDb.area() = kPlaneAreaId;
  auto planePeerDb = peerDb;
  planePeerDb.area() = kPlaneAreaId;

  decision->waitUntilRunning();
  peerUpdatesQueue_.push(PeerEvent{});
  apache::thrift::CompactSerializer serializer;
  for (const auto& db : {rawLocalDb, peerDb, planeLocalDb, planePeerDb}) {
    CO_ASSERT_TRUE(kvStoreWrapper_->setKey(
        AreaId(*db.area()),
        Constants::kAdjDbMarker.toString() + *db.thisNodeName(),
        createThriftValue(
            kVersion, *db.thisNodeName(), writeThriftObjStr(db, serializer))));
  }

  /**
   * Wait for Decision to ingest both areas before testing RPC projection.
   */
  const thrift::AdjacenciesFilter allAreas;
  const auto deadline =
      std::chrono::steady_clock::now() + kKvStorePublicationTimeout;
  while (true) {
    const auto raw =
        co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesFiltered(
            allAreas);
    if (raw.count(kSpineAreaId) && raw.count(kPlaneAreaId) &&
        raw.at(kSpineAreaId).size() == kNodesPerArea &&
        raw.at(kPlaneAreaId).size() == kNodesPerArea) {
      EXPECT_THAT(
          raw.at(kSpineAreaId),
          testing::UnorderedElementsAre(rawLocalDb, peerDb));
      break;
    }
    CO_ASSERT_TRUE(std::chrono::steady_clock::now() < deadline);
  }

  auto computedLocalDb = rawLocalDb;
  computedLocalDb.adjacencies() = {forwardAdj};
  computedLocalDb.adjacencies()->front().isOverloaded() = true;
  thrift::AdjacenciesFilter filter;
  filter.selectAreas() = kSpineOnlySet;
  const auto computed =
      co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesComputed(
          filter, /*p_bidir=*/true);
  CO_ASSERT_EQ(1, computed.size());
  EXPECT_THAT(
      computed.at(kSpineAreaId),
      testing::UnorderedElementsAre(computedLocalDb, peerDb));
  const auto decisionComputed =
      co_await decision->co_getDecisionAreaAdjacenciesComputed(
          filter, /*bidir=*/true);
  EXPECT_EQ(*decisionComputed, computed);

  const auto raw =
      co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesComputed(
          filter, /*p_bidir=*/false);
  CO_ASSERT_EQ(1, raw.size());
  EXPECT_THAT(
      raw.at(kSpineAreaId), testing::UnorderedElementsAre(rawLocalDb, peerDb));
  const auto decisionRaw =
      co_await decision->co_getDecisionAreaAdjacenciesComputed(
          filter, /*bidir=*/false);
  EXPECT_EQ(*decisionRaw, raw);
  const auto filteredRaw =
      co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesFiltered(
          filter);
  EXPECT_EQ(filteredRaw, raw);

  const auto allComputed =
      co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesComputed(
          allAreas, /*p_bidir=*/true);
  EXPECT_EQ(2, allComputed.size());
  const auto allRaw =
      co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesComputed(
          allAreas, /*p_bidir=*/false);
  CO_ASSERT_EQ(2, allRaw.size());
  EXPECT_THAT(
      allRaw.at(kSpineAreaId),
      testing::UnorderedElementsAre(rawLocalDb, peerDb));
  EXPECT_THAT(
      allRaw.at(kPlaneAreaId),
      testing::UnorderedElementsAre(planeLocalDb, planePeerDb));
  filter.selectAreas() = {"unknown-area"};
  for (const bool bidir : {true, false}) {
    const auto unknown =
        co_await getOpenrCtrlClient().co_getDecisionAreaAdjacenciesComputed(
            filter, bidir);
    EXPECT_TRUE(unknown.empty());
  }
}

TEST_F(OpenrCtrlFixture, DecisionApis) {
  {
    auto dbs = handler_
                   ->semifuture_getDecisionAdjacenciesFiltered(
                       std::make_unique<thrift::AdjacenciesFilter>())
                   .get();
    EXPECT_EQ(0, dbs->size());
  }

  {
    auto dbs = handler_
                   ->semifuture_getDecisionAreaAdjacenciesFiltered(
                       std::make_unique<thrift::AdjacenciesFilter>())
                   .get();
    EXPECT_EQ(0, dbs->size());
  }

  {
    auto routes = handler_->semifuture_getReceivedRoutes().get();
    EXPECT_EQ(0, routes->size());
  }

  {
    // Positive Test
    auto routes = handler_
                      ->semifuture_getReceivedRoutesFiltered(
                          std::make_unique<thrift::ReceivedRouteFilter>())
                      .get();
    EXPECT_EQ(0, routes->size());

    // Nevative Test
    thrift::ReceivedRouteFilter filter;
    folly::IPAddress v4Addr = folly::IPAddress("11.0.0.1");
    folly::IPAddress v6Addr = folly::IPAddress("fe80::1");
    thrift::IpPrefix v4Prefix, v6Prefix;
    v4Prefix.prefixAddress() = toBinaryAddress(v4Addr);
    v4Prefix.prefixLength() = 36; // ATTN: max mask length is 32 for IPV4
    v6Prefix.prefixAddress() = toBinaryAddress(v6Addr);
    v6Prefix.prefixLength() = 130; // ATTN: max mask length is 32 for IPV4

    filter.prefixes() = {v4Prefix};
    EXPECT_THROW(
        handler_
            ->semifuture_getReceivedRoutesFiltered(
                std::make_unique<thrift::ReceivedRouteFilter>(filter))
            .get(),
        thrift::OpenrError);

    filter.prefixes() = {v6Prefix};
    EXPECT_THROW(
        handler_
            ->semifuture_getReceivedRoutesFiltered(
                std::make_unique<thrift::ReceivedRouteFilter>(filter))
            .get(),
        thrift::OpenrError);
  }
}

CO_TEST_F(OpenrCtrlFixture, KvStoreSetApi) {
  thrift::KeyVals kvs(
      {{"key1", createThriftValue(2, "node1", std::string("value1"))},
       {"key11", createThriftValue(1, "node1", std::string("value11"))},
       {"key111", createThriftValue(1, "node1", std::string("value111"))},
       {"key2", createThriftValue(1, "node1", std::string("value2"))},
       {"key22", createThriftValue(1, "node1", std::string("value22"))},
       {"key222", createThriftValue(1, "node1", std::string("value222"))},
       {"key3", createThriftValue(1, "node3", std::string("value3"))},
       {"key33", createThriftValue(1, "node33", std::string("value33"))},
       {"key333", createThriftValue(1, "node33", std::string("value333"))}});

  thrift::KeyVals keyValsPod;
  keyValsPod["keyPod1"] =
      createThriftValue(1, "node1", std::string("valuePod1"));
  keyValsPod["keyPod2"] =
      createThriftValue(1, "node1", std::string("valuePod2"));

  thrift::KeyVals keyValsPlane;
  keyValsPlane["keyPlane1"] =
      createThriftValue(1, "node1", std::string("valuePlane1"));
  keyValsPlane["keyPlane2"] =
      createThriftValue(1, "node1", std::string("valuePlane2"));

  const std::string kSimpleNodeId = "node1";
  /*
   *
   * area list get
   *
   */
  {
    auto config = handler_->semifuture_getRunningConfigThrift().get();
    folly::F14FastSet<std::string> areas;
    for (auto const& area : *config->areas()) {
      areas.insert(*area.area_id());
    }
    EXPECT_THAT(areas, testing::SizeIs(3));
    EXPECT_THAT(
        areas,
        testing::UnorderedElementsAre(kPodAreaId, kPlaneAreaId, kSpineAreaId));
  }

  // Success
  {
    auto spineResult = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(kvs), kSpineAreaId);
    EXPECT_EQ(spineResult.noMergeReasons()->size(), 0);
    auto podResult = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(keyValsPod), kPodAreaId);
    EXPECT_EQ(podResult.noMergeReasons()->size(), 0);
    auto planeResult = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(keyValsPlane), kPlaneAreaId);
    EXPECT_EQ(planeResult.noMergeReasons()->size(), 0);
  }

  // LOOP_DETECTED
  {
    const std::string kLoopDetectionKey = "key99";
    thrift::KeyVals loopKvs(
        {{kLoopDetectionKey,
          createThriftValue(1, "node1", std::string("value1"))}});
    auto response = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(loopKvs, nodeName_), kSpineAreaId);
    auto result = *response.noMergeReasons();
    EXPECT_EQ(result.size(), 1);
    EXPECT_EQ(
        thrift::KvStoreNoMergeReason::LOOP_DETECTED, result[kLoopDetectionKey]);
  }

  // INVALID_TTL
  {
    const std::string kInvalidTtlKey = "key99";
    int64_t kInvalidTtl = -1;
    thrift::KeyVals invalidTtlKvs(
        {{kInvalidTtlKey,
          createThriftValue(1, "node1", std::string("value1"), kInvalidTtl)}});
    auto response = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(invalidTtlKvs), kSpineAreaId);
    auto result = *response.noMergeReasons();
    EXPECT_EQ(result.size(), 1);
    EXPECT_EQ(
        thrift::KvStoreNoMergeReason::INVALID_TTL, result[kInvalidTtlKey]);
  }

  // OLD_VERSION
  {
    const std::string kOldVersionKey = "key1";
    int64_t kOldVersion = 1;
    thrift::KeyVals oldVersionKvs(
        {{kOldVersionKey,
          createThriftValue(kOldVersion, "node1", std::string("value1"))}});
    auto response = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(oldVersionKvs), kSpineAreaId);
    auto result = *response.noMergeReasons();
    EXPECT_EQ(result.size(), 1);
    EXPECT_EQ(
        thrift::KvStoreNoMergeReason::OLD_VERSION, result[kOldVersionKey]);
  }

  // NO_NEED_TO_UPDATE
  {
    auto response = co_await getOpenrCtrlClient().co_setKvStoreKeyValues(
        createKeySetParams(kvs), kSpineAreaId);
    auto result = *response.noMergeReasons();
    EXPECT_EQ(result.size(), kvs.size());
    for (const auto& [_, v] : result) {
      EXPECT_EQ(thrift::KvStoreNoMergeReason::NO_NEED_TO_UPDATE, v);
    }
  }
  /*
   * TODO:
   * NO_MATCHED_KEY = 1,
   * INCONSISTENCY_DETECTED = 6,
   */
}

CO_TEST_F(OpenrCtrlFixture, KvStoreApis) {
  thrift::KeyVals kvs(
      {{"key1", createThriftValue(1, "node1", std::string("value1"))},
       {"key11", createThriftValue(1, "node1", std::string("value11"))},
       {"key111", createThriftValue(1, "node1", std::string("value111"))},
       {"key2", createThriftValue(1, "node1", std::string("value2"))},
       {"key22", createThriftValue(1, "node1", std::string("value22"))},
       {"key222", createThriftValue(1, "node1", std::string("value222"))},
       {"key3", createThriftValue(1, "node3", std::string("value3"))},
       {"key33", createThriftValue(1, "node33", std::string("value33"))},
       {"key333", createThriftValue(1, "node33", std::string("value333"))}});

  thrift::KeyVals keyValsPod;
  keyValsPod["keyPod1"] =
      createThriftValue(1, "node1", std::string("valuePod1"));
  keyValsPod["keyPod2"] =
      createThriftValue(1, "node1", std::string("valuePod2"));

  thrift::KeyVals keyValsPlane;
  keyValsPlane["keyPlane1"] =
      createThriftValue(1, "node1", std::string("valuePlane1"));
  keyValsPlane["keyPlane2"] =
      createThriftValue(1, "node1", std::string("valuePlane2"));

  /*
   *
   * area list get
   *
   */
  {
    auto config = handler_->semifuture_getRunningConfigThrift().get();
    folly::F14FastSet<std::string> areas;
    for (auto const& area : *config->areas()) {
      areas.insert(*area.area_id());
    }
    EXPECT_THAT(areas, testing::SizeIs(3));
    EXPECT_THAT(
        areas,
        testing::UnorderedElementsAre(kPodAreaId, kPlaneAreaId, kSpineAreaId));
  }

  // Key set/get
  {
    co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
        createKeySetParams(kvs), kSpineAreaId);
    co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
        createKeySetParams(keyValsPod), kPodAreaId);
    co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
        createKeySetParams(keyValsPlane), kPlaneAreaId);
  }

  {
    std::vector<std::string> filterKeys{"key11", "key2"};
    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(2, keyVals.size());
    EXPECT_EQ(kvs.at("key2"), keyVals["key2"]);
    EXPECT_EQ(kvs.at("key11"), keyVals["key11"]);
  }

  // pod keys
  {
    std::vector<std::string> filterKeys{"keyPod1"};
    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kPodAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(1, keyVals.size());
    EXPECT_EQ(keyValsPod.at("keyPod1"), keyVals["keyPod1"]);
  }

  {
    thrift::KeyDumpParams params;
    params.originatorIds()->insert("node3");
    params.keys() = {"key3"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsFilteredArea(
        params, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(3, keyVals.size());
    EXPECT_EQ(kvs.at("key3"), keyVals["key3"]);
    EXPECT_EQ(kvs.at("key33"), keyVals["key33"]);
    EXPECT_EQ(kvs.at("key333"), keyVals["key333"]);
  }

  // with areas
  {
    thrift::KeyDumpParams params;
    params.originatorIds()->insert("node1");
    params.keys() = {"keyP"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsFilteredArea(
        params, kPlaneAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(2, keyVals.size());
    EXPECT_EQ(keyValsPlane.at("keyPlane1"), keyVals["keyPlane1"]);
    EXPECT_EQ(keyValsPlane.at("keyPlane2"), keyVals["keyPlane2"]);
  }

  {
    thrift::KeyDumpParams params;
    params.originatorIds()->insert("node3");
    params.keys() = {"key3"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreHashFilteredArea(
        params, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(3, keyVals.size());
    auto value3 = kvs.at("key3");
    value3.value().reset();
    auto value33 = kvs.at("key33");
    value33.value().reset();
    auto value333 = kvs.at("key333");
    value333.value().reset();
    EXPECT_EQ(value3, keyVals["key3"]);
    EXPECT_EQ(value33, keyVals["key33"]);
    EXPECT_EQ(value333, keyVals["key333"]);
  }

  /*
   *
   * getKvStoreAreaSummary() related
   *
   */
  {
    std::set<std::string> areaSetAll{
        kPodAreaId, kPlaneAreaId, kSpineAreaId, kTestingAreaName};
    std::map<std::string, int> areaKVCountMap{};

    /*
     * get summary from KvStore for all configured areas (one extra
     * non-existent area is provided)
     */
    auto summary =
        co_await getOpenrCtrlClient().co_getKvStoreAreaSummary(areaSetAll);
    EXPECT_THAT(summary, testing::SizeIs(3));

    // map each area to the # of keyVals in each area
    areaKVCountMap[*summary.at(0).area()] = *summary.at(0).keyValsCount();
    areaKVCountMap[*summary.at(1).area()] = *summary.at(1).keyValsCount();
    areaKVCountMap[*summary.at(2).area()] = *summary.at(2).keyValsCount();
    /*
     * test # of keyVals for each area, as per config above.
     * area names are being implicitly tested as well
     */
    EXPECT_EQ(9, areaKVCountMap[kSpineAreaId]);
    EXPECT_EQ(2, areaKVCountMap[kPodAreaId]);
    EXPECT_EQ(2, areaKVCountMap[kPlaneAreaId]);
  }

  /*
   *
   * Peers APIs
   *
   */
  const thrift::PeersMap peers{
      {"peer1", createPeerSpec(Constants::kPlatformHost.toString())},
      {"peer2", createPeerSpec(Constants::kPlatformHost.toString())},
      {"peer3", createPeerSpec(Constants::kPlatformHost.toString())}};

  // do the same with non-default area
  const thrift::PeersMap peersPod{
      {"peer11", createPeerSpec(Constants::kPlatformHost.toString())},
      {"peer21", createPeerSpec(Constants::kPlatformHost.toString())},
  };

  {
    for (auto& peer : peers) {
      kvStoreWrapper_->addPeer(kSpineAreaId, peer.first, peer.second);
    }
    for (auto& peerPod : peersPod) {
      kvStoreWrapper_->addPeer(kPodAreaId, peerPod.first, peerPod.second);
    }

    auto ret =
        co_await getOpenrCtrlClient().co_getKvStorePeersArea(kSpineAreaId);

    EXPECT_EQ(3, ret.size());
    EXPECT_TRUE(ret.count("peer1"));
    EXPECT_TRUE(ret.count("peer2"));
    EXPECT_TRUE(ret.count("peer3"));
  }

  {
    kvStoreWrapper_->delPeer(kSpineAreaId, "peer2");

    auto ret =
        co_await getOpenrCtrlClient().co_getKvStorePeersArea(kSpineAreaId);
    EXPECT_EQ(2, ret.size());
    EXPECT_TRUE(ret.count("peer1"));
    EXPECT_TRUE(ret.count("peer3"));
  }

  {
    auto ret = co_await getOpenrCtrlClient().co_getKvStorePeersArea(kPodAreaId);

    EXPECT_EQ(2, ret.size());
    EXPECT_TRUE(ret.count("peer11"));
    EXPECT_TRUE(ret.count("peer21"));
  }

  {
    kvStoreWrapper_->delPeer(kPodAreaId, "peer21");

    auto ret = co_await getOpenrCtrlClient().co_getKvStorePeersArea(kPodAreaId);
    EXPECT_EQ(1, ret.size());
    EXPECT_TRUE(ret.count("peer11"));
  }

  /*
   * Not using params.prefix. Instead using keys. params.prefix will be
   * deprecated soon. There are three sub-tests with different prefix
   * key values.
   */
  {
    thrift::KeyDumpParams params;
    params.originatorIds()->insert("node3");
    params.keys() = {"key3"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsFilteredArea(
        params, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(3, keyVals.size());
    EXPECT_EQ(kvs.at("key3"), keyVals["key3"]);
    EXPECT_EQ(kvs.at("key33"), keyVals["key33"]);
    EXPECT_EQ(kvs.at("key333"), keyVals["key333"]);
  }

  {
    thrift::KeyDumpParams params;
    params.originatorIds() = {"node33"};
    params.keys() = {"key33"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsFilteredArea(
        params, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(2, keyVals.size());
    EXPECT_EQ(kvs.at("key33"), keyVals["key33"]);
    EXPECT_EQ(kvs.at("key333"), keyVals["key333"]);
  }

  {
    /*
     * Two updates because the operator is OR and originator ids for keys
     * key33 and key333 are same.
     */
    thrift::KeyDumpParams params;
    params.originatorIds() = {"node33"};
    params.keys() = {"key333"};
    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsFilteredArea(
        params, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(2, keyVals.size());
    EXPECT_EQ(kvs.at("key33"), keyVals["key33"]);
    EXPECT_EQ(kvs.at("key333"), keyVals["key333"]);
  }

  /*
   * with areas but do not use prefix (to be deprecated). use prefixes/keys
   * instead.
   */
  {
    thrift::KeyDumpParams params;
    params.originatorIds()->insert("node1");
    params.keys() = {"keyP", "keyPl"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsFilteredArea(
        params, kPlaneAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(2, keyVals.size());
    EXPECT_EQ(keyValsPlane.at("keyPlane1"), keyVals["keyPlane1"]);
    EXPECT_EQ(keyValsPlane.at("keyPlane2"), keyVals["keyPlane2"]);
  }

  /*
   * Operator is OR and params.prefix is empty.
   * Use HashFiltered
   */
  {
    thrift::KeyDumpParams params;
    params.originatorIds() = {"node3"};
    params.keys() = {"key3"};

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreHashFilteredArea(
        params, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(3, keyVals.size());
    auto value3 = kvs.at("key3");
    value3.value().reset();
    auto value33 = kvs.at("key33");
    value33.value().reset();
    auto value333 = kvs.at("key333");
    value333.value().reset();
    EXPECT_EQ(value3, keyVals["key3"]);
    EXPECT_EQ(value33, keyVals["key33"]);
    EXPECT_EQ(value333, keyVals["key333"]);
  }
}

CO_TEST_P(
    OpenrCtrlKvStoreStreamFixture,
    SubscribeAndGetKvStoreFilteredWithKeysNoTtlUpdate) {
  thrift::KeyVals kvs({
      {"key1", createThriftValue(1, "node1", std::string("value1"), 30000, 1)},
      {"key11",
       createThriftValue(1, "node1", std::string("value11"), 30000, 1)},
      {"key111",
       createThriftValue(1, "node1", std::string("value11"), 30000, 1)},
      {"key2", createThriftValue(1, "node1", std::string("value2"), 30000, 1)},
      {"key22",
       createThriftValue(1, "node1", std::string("value22"), 30000, 1)},
      {"key222",
       createThriftValue(1, "node1", std::string("value222"), 30000, 1)},
      {"key3", createThriftValue(1, "node3", std::string("value3"), 30000, 1)},
      {"key33",
       createThriftValue(1, "node33", std::string("value33"), 30000, 1)},
      {"key333",
       createThriftValue(1, "node33", std::string("value333"), 30000, 1)},
  });

  // Key set
  co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
      createKeySetParams(kvs), kSpineAreaId);

  /*
   *
   * Subscribe and Get API
   *
   */
  {
    // Add more keys and values
    const std::string key{"snoop-key"};
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(1, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(1, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(2, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(3, "node1", std::string("value1")));

    std::vector<std::string> filterKeys{key};
    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(1, keyVals.size());
    EXPECT_EQ(3, *(keyVals.at(key).version()));
    EXPECT_EQ("value1", keyVals.at(key).value().value());
  }

  {
    const std::string key{"snoop-key"};
    std::atomic<int> received{0}, diff{0};
    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);
    /*
     * Expect 10 keys in the initial dump
     * NOTE: there may be extra keys from PrefixManager & LinkMonitor)
     */
    EXPECT_LE(
        10, (*responseAndSubscription.response.begin()->keyVals()).size());
    CO_ASSERT_EQ(
        1, (*responseAndSubscription.response.begin()->keyVals()).count(key));
    EXPECT_EQ(
        responseAndSubscription.response.begin()->keyVals()->at(key),
        createThriftValue(3, "node1", std::string("value1")));

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(),
                [&received, &diff, key](auto&& t) {
                  /*
                   * Consider publication only if `key` is present
                   * NOTE: There can be updates to prefix or adj keys
                   */
                  if (!t.hasValue() || !t->keyVals()->count(key)) {
                    return;
                  }
                  auto& pub = *t;
                  EXPECT_EQ(1, (*pub.keyVals()).size());
                  ASSERT_EQ(1, (*pub.keyVals()).count(key));
                  EXPECT_EQ("value1", (*pub.keyVals()).at(key).value().value());

                  /**
                   * Expect incremental version for every received update
                   * and hence diff between them should always be constant
                   */
                  if (!received) {
                    diff = received - *(*pub.keyVals()).at(key).version();
                  }
                  EXPECT_EQ(
                      diff, received - *(*pub.keyVals()).at(key).version());
                  received++;
                });
    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(4, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(4, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(5, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(6, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kPodAreaId,
        key,
        createThriftValue(7, "node1", std::string("value1")),
        std::nullopt);
    kvStoreWrapper_->setKey(
        kPlaneAreaId,
        key,
        createThriftValue(8, "node1", std::string("value1")),
        std::nullopt);

    // Check we should receive 3 updates in kSpineAreaId
    while (received < 3) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * No entry is found in the initial shapshot
   * Matching prefixes get injected later.
   * AND operator is used. There are two clients for kv store updates.
   */
  {
    std::atomic<int> received{0};
    const std::string key{"key4"};
    const std::string random_key{"random_key"};
    std::vector<std::string> keys = {key, random_key};
    thrift::KeyDumpParams filter;
    filter.keys() = keys;
    filter.originatorIds() = {"node1", "node2", "node3", "node33"};
    filter.oper() = thrift::FilterOperator::AND;

    auto handler_other = handler_;
    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    auto responseAndSubscription_other =
        co_await handler_other->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    /* key4 and random_key don't exist already */
    EXPECT_LE(0, (*responseAndSubscription.response.begin()->keyVals()).size());
    CO_ASSERT_EQ(
        0, (*responseAndSubscription.response.begin()->keyVals()).count(key));
    EXPECT_LE(
        0, (*responseAndSubscription_other.response.begin()->keyVals()).size());
    CO_ASSERT_EQ(
        0,
        (*responseAndSubscription_other.response.begin()->keyVals())
            .count(key));

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, key](auto&& t) {
                  /*
                   * Consider publication only if `key` is present
                   * NOTE: There can be updates to prefix or adj keys
                   */
                  if (!t.hasValue() || !t->keyVals()->count(key)) {
                    return;
                  }
                  auto& pub = *t;
                  EXPECT_EQ(1, (*pub.keyVals()).size());
                  ASSERT_EQ(1, (*pub.keyVals()).count(key));
                  EXPECT_EQ("value4", (*pub.keyVals()).at(key).value().value());
                  received++;
                });

    auto subscription_other =
        std::move(responseAndSubscription_other.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(),
                [&received, random_key](auto&& t) {
                  if (!t.hasValue() || !t->keyVals()->count(random_key)) {
                    return;
                  }
                  auto& pub = *t;
                  EXPECT_EQ(1, (*pub.keyVals()).size());
                  ASSERT_EQ(1, (*pub.keyVals()).count(random_key));
                  EXPECT_EQ(
                      "value_random",
                      (*pub.keyVals()).at(random_key).value().value());
                  received++;
                });

    /* There are two clients */
    EXPECT_EQ(2, numKvStoreSubscribers());

    /* key4 and random_prefix keys are getting added for the first time */
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(1, "node1", std::string("value4")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        random_key,
        createThriftValue(1, "node1", std::string("value_random")));

    // Check we should receive 2 updates
    while (received < 2) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    subscription_other.cancel();
    co_await folly::coro::toTask(std::move(subscription_other).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * Initial kv store snapshot has matching entries
   * More Matching prefixes get injected later.
   * AND operator is used in the filter.
   */
  {
    std::atomic<int> received{0};
    const std::string key{"key333"};
    thrift::KeyDumpParams filter;
    filter.keys() = {"key33"};
    filter.originatorIds() = {"node1", "node2", "node3", "node33"};
    filter.oper() = thrift::FilterOperator::AND;

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    /* prefix key is key33. kv store has key33 and key333 */
    EXPECT_LE(2, responseAndSubscription.response.begin()->keyVals()->size());
    CO_ASSERT_EQ(
        1, responseAndSubscription.response.begin()->keyVals()->count(key));
    CO_ASSERT_EQ(
        1,
        responseAndSubscription.response.begin()->keyVals()->count("key333"));

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, key](auto&& t) {
                  /*
                   * Consider publication only if `key` is present
                   * NOTE: There can be updates to prefix or adj keys
                   */
                  if (!t.hasValue() || !t->keyVals()->count(key)) {
                    return;
                  }
                  auto& pub = *t;
                  EXPECT_EQ(1, (*pub.keyVals()).size());
                  ASSERT_EQ(1, (*pub.keyVals()).count(key));
                  /*
                   * Validates value is set with KeyDumpParams.doNotPublishValue
                   * = false
                   */
                  EXPECT_EQ(
                      "value333", (*pub.keyVals()).at(key).value().value());
                  received++;
                });

    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(2, "node33", std::string("value333")));

    // Check we should receive-1 updates
    while (received < 1) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * Initial kv store snapshot has matching entries
   * More Matching prefixes get injected later.
   * Prefix is a regex and operator is OR.
   */
  {
    std::atomic<int> received{0};
    const std::string key{"key33.*"};
    std::vector<std::string> keys = {"key33.*"};
    thrift::KeyDumpParams filter;
    filter.keys() = keys;
    filter.originatorIds() = {"node1", "node2", "node3", "node33"};
    filter.oper() = thrift::FilterOperator::OR;

    folly::F14FastMap<std::string, std::string> keyvals;
    keyvals["key33"] = "value33";
    keyvals["key333"] = "value333";

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    EXPECT_LE(2, (*responseAndSubscription.response.begin()->keyVals()).size());
    CO_ASSERT_EQ(
        1,
        (*responseAndSubscription.response.begin()->keyVals()).count("key33"));
    CO_ASSERT_EQ(
        1,
        (*responseAndSubscription.response.begin()->keyVals()).count("key333"));

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, keyvals](auto&& t) {
                  if (!t.hasValue()) {
                    return;
                  }

                  for (const auto& kv : keyvals) {
                    if (!t->keyVals()->count(kv.first)) {
                      continue;
                    }
                    auto& pub = *t;
                    EXPECT_EQ(1, (*pub.keyVals()).size());
                    ASSERT_EQ(1, (*pub.keyVals()).count(kv.first));
                    EXPECT_EQ(
                        kv.second,
                        (*pub.keyVals()).at(kv.first).value().value());
                    received++;
                  }
                });

    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key333",
        createThriftValue(3, "node33", std::string("value333")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key33",
        createThriftValue(3, "node33", std::string("value33")));

    // Check we should receive 2 updates
    while (received < 2) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * Multiple matching keys
   * AND operator is used
   */
  {
    std::atomic<int> received{0};
    const std::string key{"test-key"};
    std::vector<std::string> keys = {"key1", key, "key3"};
    folly::F14FastMap<std::string, std::string> keyvals;
    keyvals["key1"] = "value1";
    keyvals["key3"] = "value3";
    keyvals[key] = "value1";

    thrift::KeyDumpParams filter;
    filter.keys() = keys;
    filter.originatorIds() = {"node1", "node2", "node3", "node33"};
    filter.oper() = thrift::FilterOperator::AND;

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    EXPECT_LE(3, (*responseAndSubscription.response.begin()->keyVals()).size());
    EXPECT_EQ(
        0, (*responseAndSubscription.response.begin()->keyVals()).count(key));
    CO_ASSERT_EQ(
        1,
        (*responseAndSubscription.response.begin()->keyVals()).count("key1"));
    CO_ASSERT_EQ(
        1,
        (*responseAndSubscription.response.begin()->keyVals()).count("key3"));

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, keyvals](auto&& t) {
                  if (!t.hasValue()) {
                    return;
                  }

                  bool found = false;
                  auto& pub = *t;
                  for (const auto& kv : keyvals) {
                    if (t->keyVals()->count(kv.first)) {
                      EXPECT_EQ(1, (*pub.keyVals()).size());
                      ASSERT_EQ(1, (*pub.keyVals()).count(kv.first));
                      EXPECT_EQ(
                          kv.second,
                          (*pub.keyVals()).at(kv.first).value().value());
                      received++;
                      found = true;
                    }
                  }
                  if (!found) {
                    return;
                  }
                });

    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(4, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key1",
        createThriftValue(4, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key3",
        createThriftValue(4, "node3", std::string("value3")));

    // Check we should receive 3 updates
    while (received < 3) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * OR operator is used. A random-prefix is injected which matches only
   * originator-id.
   */
  {
    std::atomic<int> received{0};
    const std::string key{"test-key"};
    std::vector<std::string> keys = {"key1", key, "key3"};
    thrift::KeyDumpParams filter;
    filter.keys() = keys;
    filter.originatorIds() = {"node1", "node2", "node3", "node33"};
    filter.oper() = thrift::FilterOperator::OR;

    folly::F14FastMap<std::string, std::string> keyvals;
    keyvals["key1"] = "value1";
    keyvals["key3"] = "value3";
    keyvals[key] = "value1";
    keyvals["random-prefix"] = "value1";

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    EXPECT_LE(3, (*responseAndSubscription.response.begin()->keyVals()).size());
    EXPECT_EQ(
        1, (*responseAndSubscription.response.begin()->keyVals()).count(key));
    CO_ASSERT_EQ(
        1,
        (*responseAndSubscription.response.begin()->keyVals()).count("key1"));
    CO_ASSERT_EQ(
        1,
        (*responseAndSubscription.response.begin()->keyVals()).count("key3"));

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, keyvals](auto&& t) {
                  if (!t.hasValue()) {
                    return;
                  }

                  bool found = false;
                  auto& pub = *t;
                  for (const auto& kv : keyvals) {
                    if (t->keyVals()->count(kv.first)) {
                      EXPECT_EQ(1, (*pub.keyVals()).size());
                      ASSERT_EQ(1, (*pub.keyVals()).count(kv.first));
                      EXPECT_EQ(
                          kv.second,
                          (*pub.keyVals()).at(kv.first).value().value());
                      received++;
                      found = true;
                    }
                  }
                  if (!found) {
                    return;
                  }
                });

    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(5, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key1",
        createThriftValue(5, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key3",
        createThriftValue(5, "node3", std::string("value3")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "random-prefix",
        createThriftValue(1, "node1", std::string("value1")));

    // Check we should receive 4 updates
    while (received < 4) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * No matching originator id in initial snapshot
   */
  {
    std::atomic<int> received{0};
    const std::string key{"test_key"};
    std::vector<std::string> keys = {"key1", "key2", "key3", key};
    thrift::KeyDumpParams filter;
    filter.keys() = keys;
    filter.originatorIds()->insert("node10");
    filter.oper() = thrift::FilterOperator::AND;

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    /* The key is not in kv store */
    EXPECT_LE(0, (*responseAndSubscription.response.begin()->keyVals()).size());

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, key](auto&& t) {
                  if (!t.hasValue() || !t->keyVals()->count(key)) {
                    return;
                  }
                  auto& pub = *t;
                  EXPECT_EQ(1, (*pub.keyVals()).size());
                  ASSERT_EQ(1, (*pub.keyVals()).count(key));
                  EXPECT_EQ("value1", (*pub.keyVals()).at(key).value().value());
                  received++;
                });

    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(10, "node10", std::string("value1")));

    // Check we should receive 1 updates
    while (received < 1) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * Subscribe and Get API
   * No matching originator id
   * Operator OR is used. Matching is based on prefix keys only
   */
  {
    std::atomic<int> received{0};
    const std::string key{"test_key"};
    thrift::KeyDumpParams filter;
    filter.keys() = {"key1", "key2", "key3", key};
    filter.originatorIds()->insert("node10");
    filter.oper() = thrift::FilterOperator::OR;

    folly::F14FastMap<std::string, std::string> keyvals;
    keyvals["key1"] = "value1";
    keyvals["key2"] = "value2";
    keyvals["key3"] = "value3";
    keyvals[key] = "value1";
    keyvals["random-prefix-2"] = "value1";

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(
            thrift::KeyDumpParams(), kSpineOnlySet);

    EXPECT_LE(0, (*responseAndSubscription.response.begin()->keyVals()).size());

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [&received, keyvals](auto&& t) {
                  if (!t.hasValue()) {
                    return;
                  }

                  for (const auto& kv : keyvals) {
                    if (!t->keyVals()->count(kv.first)) {
                      continue;
                    }
                    auto& pub = *t;
                    EXPECT_EQ(1, (*pub.keyVals()).size());
                    ASSERT_EQ(1, (*pub.keyVals()).count(kv.first));
                    EXPECT_EQ(
                        kv.second,
                        (*pub.keyVals()).at(kv.first).value().value());
                    received++;
                  }
                });

    EXPECT_EQ(1, numKvStoreSubscribers());
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key1",
        createThriftValue(20, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key2",
        createThriftValue(20, "node2", std::string("value2")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "key3",
        createThriftValue(20, "node3", std::string("value3")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(20, "node1", std::string("value1")));
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        "random-prefix-2",
        createThriftValue(20, "node1", std::string("value1")));

    // Check we should receive-4 updates
    while (received < 4) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }
}

CO_TEST_P(
    OpenrCtrlKvStoreStreamFixture,
    SubscribeAndGetKvStoreFilteredWithKeysTtlUpdateOption) {
  thrift::KeyVals kvs({
      {"key1", createThriftValue(1, "node1", std::string("value1"), 30000, 1)},
      {"key11",
       createThriftValue(1, "node1", std::string("value11"), 30000, 1)},
      {"key111",
       createThriftValue(1, "node1", std::string("value111"), 30000, 1)},
      {"key2", createThriftValue(1, "node1", std::string("value2"), 30000, 1)},
      {"key22",
       createThriftValue(1, "node1", std::string("value22"), 30000, 1)},
      {"key222",
       createThriftValue(1, "node1", std::string("value222"), 30000, 1)},
      {"key3", createThriftValue(1, "node3", std::string("value3"), 30000, 1)},
      {"key33",
       createThriftValue(1, "node33", std::string("value33"), 30000, 1)},
      {"key333",
       createThriftValue(1, "node33", std::string("value333"), 30000, 1)},
  });

  // Key set
  co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
      createKeySetParams(kvs), kSpineAreaId);

  /*
   * ignoreTTL = false is specified in filter.
   * Client should receive publication associated with TTL update
   */
  {
    const std::string key{"key1"};
    const folly::F14FastMap<std::string, std::string> keyvals{{key, "value1"}};
    thrift::KeyDumpParams filter;
    filter.keys() = {key};
    filter.ignoreTtl() = false;
    filter.originatorIds()->insert("node1");
    filter.oper() = thrift::FilterOperator::AND;

    const auto value = createThriftValue(
        1 /* version */,
        "node1",
        "value1",
        30000 /* ttl*/,
        5 /* ttl version */,
        0 /* hash */);

    auto thriftValue = value;
    thriftValue.value().reset();
    kvStoreWrapper_->setKey(kSpineAreaId, "key1", thriftValue);

    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(filter, kSpineOnlySet);

    EXPECT_LE(3, (*responseAndSubscription.response.begin()->keyVals()).size());
    for (const auto& key_ : {"key1", "key11", "key111"}) {
      EXPECT_EQ(
          1,
          (*responseAndSubscription.response.begin()->keyVals()).count(key_));
    }

    EXPECT_EQ(
        0,
        (*responseAndSubscription.response.begin()->keyVals()).count("key2"));
    const auto& val1 =
        (*responseAndSubscription.response.begin()->keyVals())["key1"];
    CO_ASSERT_EQ(true, val1.value().has_value()); /* value is non-null */
    EXPECT_EQ(1, *val1.version());
    EXPECT_LT(10000, *val1.ttl());
    EXPECT_EQ(5, *val1.ttlVersion()); /* Reflects updated TTL version */

    std::atomic<bool> newTtlVersionSeen = false;
    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(),
                [keyvals, &newTtlVersionSeen](auto&& t) {
                  if (!t.hasValue()) {
                    return;
                  }

                  for (const auto& kv : keyvals) {
                    if (!t->keyVals()->count(kv.first)) {
                      continue;
                    }
                    auto& pub = *t;
                    ASSERT_EQ(1, (*pub.keyVals()).count(kv.first));
                    if ((*pub.keyVals()).count("key1") == 1) {
                      const auto& val = (*pub.keyVals())["key1"];
                      if (*val.ttlVersion() == 6) {
                        newTtlVersionSeen = true;
                        /* TTL update has no value */
                        EXPECT_EQ(false, val.value().has_value());
                        EXPECT_EQ(1, (*pub.keyVals()).size());
                      }
                    }
                  }
                });

    EXPECT_EQ(1, numKvStoreSubscribers());

    // TTL update
    auto thriftValue2 = value;
    thriftValue2.value().reset();
    thriftValue2.ttl() = 50000;
    *thriftValue2.ttlVersion() += 1;
    kvStoreWrapper_->setKey(kSpineAreaId, key, thriftValue2);

    // Wait until new TTL version is seen.
    while (!newTtlVersionSeen) {
      std::this_thread::yield();
    }

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }

  /*
   * ignoreTTL = true is specified in filter.
   * Client should not receive publication associated with TTL update
   */
  {
    const std::string key{"key3"};
    thrift::KeyDumpParams filter;
    filter.keys() = {key};
    filter.ignoreTtl() = true;
    filter.originatorIds()->insert("node3");
    filter.originatorIds()->insert("node33");
    folly::F14FastMap<std::string, std::string> keyvals;
    keyvals[key] = "value3";
    filter.oper() = thrift::FilterOperator::AND;

    const auto value = createThriftValue(
        1 /* version */,
        "node3",
        "value3",
        20000 /* ttl*/,
        5 /* ttl version */,
        0 /* hash */);

    auto thriftValue = value;
    thriftValue.value().reset();
    kvStoreWrapper_->setKey(kSpineAreaId, "key3", thriftValue);
    auto responseAndSubscription =
        co_await handler_->co_subscribeAndDumpKvStore(filter, kSpineOnlySet);

    EXPECT_LE(3, (*responseAndSubscription.response.begin()->keyVals()).size());
    for (const auto& key_ : {"key3", "key33", "key333"}) {
      EXPECT_EQ(
          1,
          (*responseAndSubscription.response.begin()->keyVals()).count(key_));
    }

    EXPECT_EQ(
        0,
        (*responseAndSubscription.response.begin()->keyVals()).count("key2"));
    const auto& val1 =
        (*responseAndSubscription.response.begin()->keyVals())["key3"];
    CO_ASSERT_EQ(true, val1.value().has_value());
    EXPECT_EQ(1, *val1.version());
    EXPECT_LT(10000, *val1.ttl());
    EXPECT_EQ(5, *val1.ttlVersion()); /* Reflects updated TTL version */

    auto subscription =
        std::move(responseAndSubscription.stream)
            .toClientStreamUnsafeDoNotUse()
            .subscribeExTry(
                folly::getEventBaseKeepAlive(), [keyvals](auto&& t) {
                  if (!t.hasValue()) {
                    return;
                  }

                  for (const auto& kv : keyvals) {
                    if (!t->keyVals()->count(kv.first)) {
                      continue;
                    }
                    auto& pub = *t;
                    EXPECT_EQ(1, (*pub.keyVals()).size());
                    ASSERT_EQ(1, (*pub.keyVals()).count(kv.first));
                    if ((*pub.keyVals()).count("key3") == 1) {
                      const auto& val = (*pub.keyVals())["key3"];
                      EXPECT_LE(6, *val.ttlVersion());
                    }
                  }
                });

    EXPECT_EQ(1, numKvStoreSubscribers());

    // TTL update
    auto thriftValue2 = value;
    thriftValue2.value().reset();
    thriftValue2.ttl() = 30000;
    *thriftValue2.ttlVersion() += 1;
    /* No TTL update message should be received */
    kvStoreWrapper_->setKey(kSpineAreaId, key, thriftValue2);

    /* Check that the TTL version is updated */
    std::vector<std::string> filterKeys{key};
    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyVals = *pub.keyVals();
    EXPECT_EQ(1, keyVals.size());
    EXPECT_EQ(1, *(keyVals.at(key).version()));
    EXPECT_EQ(true, keyVals.at(key).value().has_value());
    EXPECT_EQ(thriftValue2.ttlVersion(), keyVals.at(key).ttlVersion());

    // Check we should receive 0 update.
    std::this_thread::yield();

    // Cancel subscription
    subscription.cancel();
    co_await folly::coro::toTask(std::move(subscription).futureJoin());

    // Wait until publisher is destroyed
    while (numKvStoreSubscribers() != 0) {
      std::this_thread::yield();
    }
  }
}

/*
 * Verify that we can subscribe kvStore without value.
 * We use filters exactly mimicking what is needed for kvstore monitor.
 * Verify both in initial full dump and incremental updates we do not
 * see value.
 */
CO_TEST_P(
    OpenrCtrlKvStoreStreamFixture, SubscribeAndGetKvStoreFilteredWithoutValue) {
  thrift::KeyVals keyVals;
  keyVals["key1"] =
      createThriftValue(1, "node1", std::string("value1"), 30000, 1);
  keyVals["key2"] =
      createThriftValue(1, "node1", std::string("value2"), 30000, 1);

  // Key set
  co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
      createKeySetParams(keyVals), kSpineAreaId);

  /*
   * doNotPublishValue = true is specified in filter.
   * ignoreTTL = false is specified in filter.
   * Client should receive publication associated with TTL update
   */
  thrift::KeyDumpParams filter;
  filter.ignoreTtl() = false;
  filter.doNotPublishValue() = true;

  auto responseAndSubscription =
      co_await handler_->co_subscribeAndDumpKvStore(filter, kSpineOnlySet);

  auto initialPub = responseAndSubscription.response.begin();
  EXPECT_EQ(2, (*initialPub->keyVals()).size());
  // Verify timestamp is set
  EXPECT_TRUE(initialPub->timestamp_ms().has_value());
  for (const auto& key_ : {"key1", "key2"}) {
    EXPECT_EQ(1, (*initialPub->keyVals()).count(key_));
    const auto& val1 = (*initialPub->keyVals())[key_];
    EXPECT_FALSE(val1.value().has_value()); /* value is null */
    EXPECT_EQ(1, *val1.version());
    EXPECT_LT(10000, *val1.ttl());
    EXPECT_EQ(1, *val1.ttlVersion());
  }

  std::atomic<bool> newUpdateSeen = false;
  // Test key which gets updated.
  auto test_key = "key1";

  auto subscription =
      std::move(responseAndSubscription.stream)
          .toClientStreamUnsafeDoNotUse()
          .subscribeExTry(
              folly::getUnsafeMutableGlobalEventBase(),
              [&test_key, &newUpdateSeen](
                  folly::Try<openr::thrift::Publication>&& t) mutable {
                if (!t.hasValue()) {
                  return;
                }

                auto& pub = *t;
                ASSERT_EQ(1, (*pub.keyVals()).count(test_key));
                const auto& val = (*pub.keyVals())[test_key];
                if (*val.ttlVersion() < 2) {
                  /*
                   * Ignore this version since it is NOT the update
                   * the subscriber interested in
                   */
                  return;
                }

                newUpdateSeen = true;
                // Verify no value seen in update
                ASSERT_EQ(false, val.value().has_value());
                // Verify ttl timestamp
                EXPECT_LE(30000, *val.ttl());
                EXPECT_GE(50000, *val.ttl());
                // Verify timestamp is set
                EXPECT_TRUE(pub.timestamp_ms().has_value());
              });

  EXPECT_EQ(1, numKvStoreSubscribers());

  // Update value and publish to verify incremental update also filters value
  auto thriftValue2 = keyVals[test_key];
  thriftValue2.value() = "value_updated";
  thriftValue2.ttl() = 50000;
  *thriftValue2.ttlVersion() += 1;
  kvStoreWrapper_->setKey(kSpineAreaId, test_key, thriftValue2);

  // Wait until new update is seen by stream subscriber
  while (!newUpdateSeen) {
    std::this_thread::yield();
  }

  // Cancel subscription
  subscription.cancel();
  co_await folly::coro::toTask(std::move(subscription).futureJoin());

  // Wait until publisher is destroyed
  while (numKvStoreSubscribers() != 0) {
    std::this_thread::yield();
  }
}

TEST_F(OpenrCtrlFixture, LinkMonitorApis) {
  // create an interface
  auto nlEventsInjector =
      std::make_shared<NetlinkEventsInjector>(nlSock_.get());

  nlEventsInjector->sendLinkEvent("po1011", 100, true);
  const std::string ifName = "po1011";
  const std::string adjName = "night@king";

  {
    handler_->semifuture_setNodeOverload().get();
    handler_->semifuture_unsetNodeOverload().get();
  }

  {
    handler_
        ->semifuture_setInterfaceOverload(std::make_unique<std::string>(ifName))
        .get();
    handler_
        ->semifuture_unsetInterfaceOverload(
            std::make_unique<std::string>(ifName))
        .get();
  }

  {
    handler_
        ->semifuture_setInterfaceMetric(
            std::make_unique<std::string>(ifName), 110)
        .get();
    handler_
        ->semifuture_unsetInterfaceMetric(std::make_unique<std::string>(ifName))
        .get();
  }

  {
    handler_
        ->semifuture_setAdjacencyMetric(
            std::make_unique<std::string>(ifName),
            std::make_unique<std::string>(adjName),
            110)
        .get();
    handler_
        ->semifuture_unsetAdjacencyMetric(
            std::make_unique<std::string>(ifName),
            std::make_unique<std::string>(adjName))
        .get();
  }

  {
    handler_->semifuture_setNodeInterfaceMetricIncrement(10).get();
    handler_->semifuture_unsetNodeInterfaceMetricIncrement().get();
  }

  {
    handler_
        ->semifuture_setInterfaceMetricIncrement(
            std::make_unique<std::string>(ifName), 10)
        .get();
    handler_
        ->semifuture_unsetInterfaceMetricIncrement(
            std::make_unique<std::string>(ifName))
        .get();
  }

  {
    auto reply = handler_->semifuture_getInterfaces().get();
    EXPECT_EQ(nodeName_, *reply->thisNodeName());
    EXPECT_FALSE(*reply->isOverloaded());
    EXPECT_EQ(1, reply->interfaceDetails()->size());
  }

  {
    auto ret = handler_->semifuture_getOpenrVersion().get();
    EXPECT_LE(*(ret->lowestSupportedVersion()), *(ret->version()));
  }

  {
    auto info = handler_->semifuture_getBuildInfo().get();
    EXPECT_NE("", *(info->buildMode()));
  }

  {
    thrift::AdjacenciesFilter filter;
    filter.selectAreas() = {kSpineAreaId};
    auto adjDbs =
        handler_
            ->semifuture_getLinkMonitorAdjacenciesFiltered(
                std::make_unique<thrift::AdjacenciesFilter>(std::move(filter)))
            .get();
    EXPECT_EQ(0, adjDbs->begin()->adjacencies()->size());
  }

  {
    thrift::AdjacenciesFilter filter;
    filter.selectAreas() = {kSpineAreaId};
    auto adjDbs =
        handler_
            ->semifuture_getLinkMonitorAreaAdjacenciesFiltered(
                std::make_unique<thrift::AdjacenciesFilter>(std::move(filter)))
            .get();
    EXPECT_EQ(
        0, adjDbs->operator[](kSpineAreaId).begin()->adjacencies()->size());
  }
}

TEST_F(OpenrCtrlFixture, PersistentStoreApis) {
  {
    handler_
        ->semifuture_setConfigKey(
            std::make_unique<std::string>("key1"),
            std::make_unique<std::string>("value1"))
        .get();
  }

  {
    handler_
        ->semifuture_setConfigKey(
            std::make_unique<std::string>("key2"),
            std::make_unique<std::string>("value2"))
        .get();
  }

  {
    handler_->semifuture_eraseConfigKey(std::make_unique<std::string>("key1"))
        .get();
  }

  {
    auto ret =
        handler_->semifuture_getConfigKey(std::make_unique<std::string>("key2"))
            .get();
    EXPECT_EQ("value2", *ret);
  }

  {
    EXPECT_THROW(
        handler_->semifuture_getConfigKey(std::make_unique<std::string>("key1"))
            .get(),
        thrift::OpenrError);
  }
}

TEST_F(OpenrCtrlFixture, RibPolicy) {
  // Set API
  {
    // Create valid rib policy
    thrift::RibRouteActionWeight actionWeight;
    actionWeight.area_to_weight()->emplace("test-area", 2);
    actionWeight.neighbor_to_weight()->emplace("nbr", 3);
    thrift::RibPolicyStatement policyStatement;
    policyStatement.matcher()->prefixes() = std::vector<thrift::IpPrefix>();
    policyStatement.action()->set_weight() = actionWeight;
    thrift::RibPolicy policy;
    policy.statements()->emplace_back(policyStatement);
    policy.ttl_secs() = 1;

    EXPECT_NO_THROW(handler_
                        ->semifuture_setRibPolicy(
                            std::make_unique<thrift::RibPolicy>(policy))
                        .get());
  }

  // Get API
  {
    EXPECT_NO_THROW(handler_->semifuture_getRibPolicy().get());
  }

  // Clear API
  {
    // Clear Rib Policy and expect no error as rib policy exists
    EXPECT_NO_THROW(handler_->semifuture_clearRibPolicy().get());

    // An attempt to clear non-existing rib policy will show a message.
    EXPECT_THROW(
        handler_->semifuture_clearRibPolicy().get(), thrift::OpenrError);
  }

  // Using Get API after clearing rib policy will show a message.
  {
    EXPECT_THROW(handler_->semifuture_getRibPolicy().get(), thrift::OpenrError);
  }
}

CO_TEST_F(OpenrCtrlFixture, PersistSelfOriginatedKeyApi) {
  const std::string key1 = "persist-key1";
  const std::string value1 = "persist-value1";
  const std::string updatedValue = "persist-value-updated";
  const std::vector<std::string> filterKeys{key1};

  // Test 1: Persist a new key-value pair
  {
    auto reader = dispatcher_->getReader({key1});
    thrift::KeyVals keyVals;
    keyVals[key1] = createThriftValue(0, nodeName_, value1);

    thrift::KeySetParams params;
    params.keyVals() = keyVals;

    co_await getOpenrCtrlClient().co_persistSelfOriginatedKey(
        params, kSpineAreaId);
    EXPECT_TRUE((co_await folly::coro::timeout(
                     reader.getCoro(), kKvStorePublicationTimeout))
                    .hasValue());

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyValsRead = *pub.keyVals();
    EXPECT_EQ(1, keyValsRead.size());
    EXPECT_EQ(1, keyValsRead.count(key1));
    EXPECT_EQ(value1, *keyValsRead.at(key1).value());
    EXPECT_EQ(1, *keyValsRead.at(key1).version());
    EXPECT_EQ(nodeName_, *keyValsRead.at(key1).originatorId());
  }

  // Test 2: Update an existing persisted key with new value
  {
    auto reader = dispatcher_->getReader({key1});
    thrift::KeyVals keyVals;
    keyVals[key1] = createThriftValue(0, nodeName_, updatedValue);

    thrift::KeySetParams params;
    params.keyVals() = keyVals;

    co_await getOpenrCtrlClient().co_persistSelfOriginatedKey(
        params, kSpineAreaId);
    EXPECT_TRUE((co_await folly::coro::timeout(
                     reader.getCoro(), kKvStorePublicationTimeout))
                    .hasValue());

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyValsRead = *pub.keyVals();
    EXPECT_EQ(1, keyValsRead.size());
    EXPECT_EQ(1, keyValsRead.count(key1));
    EXPECT_EQ(updatedValue, *keyValsRead.at(key1).value());
    EXPECT_EQ(2, *keyValsRead.at(key1).version());
    EXPECT_EQ(nodeName_, *keyValsRead.at(key1).originatorId());
  }
}

CO_TEST_F(OpenrCtrlFixture, UnsetSelfOriginatedKeyApi) {
  const std::string key1 = "unset-key1";
  const std::string value1 = "unset-value1";
  const std::string finalValue = "unset-final-value";
  const std::vector<std::string> filterKeys{key1};

  // Persist a key first
  {
    auto reader = dispatcher_->getReader({key1});
    thrift::KeyVals keyVals;
    keyVals[key1] = createThriftValue(0, nodeName_, value1);

    thrift::KeySetParams params;
    params.keyVals() = keyVals;

    co_await getOpenrCtrlClient().co_persistSelfOriginatedKey(
        params, kSpineAreaId);
    EXPECT_TRUE((co_await folly::coro::timeout(
                     reader.getCoro(), kKvStorePublicationTimeout))
                    .hasValue());

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyValsRead = *pub.keyVals();
    EXPECT_EQ(1, keyValsRead.size());
    EXPECT_EQ(1, keyValsRead.count(key1));
    EXPECT_EQ(value1, *keyValsRead.at(key1).value());
    EXPECT_EQ(1, *keyValsRead.at(key1).version());
    EXPECT_EQ(nodeName_, *keyValsRead.at(key1).originatorId());
  }

  // Unset the persisted key with a final value
  {
    auto reader = dispatcher_->getReader({key1});
    thrift::KeyVals keyVals;
    keyVals[key1] = createThriftValue(0, nodeName_, finalValue);

    thrift::KeySetParams params;
    params.keyVals() = keyVals;

    co_await getOpenrCtrlClient().co_unsetSelfOriginatedKey(
        params, kSpineAreaId);
    EXPECT_TRUE((co_await folly::coro::timeout(
                     reader.getCoro(), kKvStorePublicationTimeout))
                    .hasValue());

    auto pub = co_await getOpenrCtrlClient().co_getKvStoreKeyValsArea(
        filterKeys, kSpineAreaId);
    auto keyValsRead = *pub.keyVals();
    EXPECT_EQ(1, keyValsRead.size());
    EXPECT_EQ(1, keyValsRead.count(key1));
    EXPECT_EQ(finalValue, *keyValsRead.at(key1).value());
    // Version should be incremented from 1 to 2
    EXPECT_EQ(2, *keyValsRead.at(key1).version());
    EXPECT_EQ(nodeName_, *keyValsRead.at(key1).originatorId());
    // Verify the key is no longer in self-originated key list
    auto selfOriginatedKeys =
        kvStoreWrapper_->dumpAllSelfOriginated(kSpineAreaId);
    EXPECT_EQ(0, selfOriginatedKeys.count(key1));
  }
}

CO_TEST_F(OpenrCtrlFixture, VerifyDataPathTest) {
  thrift::KeyVals kvs(
      {{"key1", createThriftValue(1, "node1", std::string("value1"), 30000, 1)},
       {"key11",
        createThriftValue(1, "node1", std::string("value11"), 30000, 1)},
       {"key111",
        createThriftValue(1, "node1", std::string("value11"), 30000, 1)}});

  /*
   * will get same thrift publications as OpenrCtrlHandler
   * filters are the same as filters of OpenrCtrlHandlerReader
   */
  auto reader = dispatcher_->getReader();

  // set new keyVals in KvStore
  co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
      createKeySetParams(kvs), kSpineAreaId);

  auto maybePub = co_await folly::coro::timeout(
      reader.getCoro(), kKvStorePublicationTimeout);
  CO_ASSERT_TRUE(maybePub.hasValue());

  auto expectedPublication = createThriftPublication(
      kvs,
      {}, /* expiredKeys */
      {}, /* nodeIds */
      {} /* keysToUpdate */,
      kSpineAreaId);

  folly::variant_match(
      std::move(maybePub).value(),
      [&expectedPublication](thrift::Publication&& pub) {
        EXPECT_TRUE(
            equalPublication(std::move(pub), std::move(expectedPublication)));
      },
      [](thrift::InitializationEvent&&) {});
}

TEST_F(OpenrCtrlFixture, DispatcherApiTest) {
  std::vector<std::string> filter1{"adj:", "prefix:"};
  std::vector<std::string> filter2{"key7:", "key10:", "key25"};
  std::vector<std::string> filter3{"key3:", "key7"};

  auto reader1 = dispatcher_->getReader(filter1);
  auto reader2 = dispatcher_->getReader(filter2);
  auto reader3 = dispatcher_->getReader(filter3);

  auto resp = handler_->semifuture_getDispatcherFilters().get();

  // check returned ptr is non-null
  EXPECT_NE(resp, nullptr);

  auto filters = *resp;

  EXPECT_NE(
      std::find(filters.cbegin(), filters.cend(), filter1), filters.cend());
  EXPECT_NE(
      std::find(filters.cbegin(), filters.cend(), filter2), filters.cend());
  EXPECT_NE(
      std::find(filters.cbegin(), filters.cend(), filter3), filters.cend());
}

void
checkKvs(thrift::KeyVals& l, thrift::KeyVals& r) {
  EXPECT_EQ(l.size(), r.size());
  for (const auto& [k, v] : l) {
    EXPECT_TRUE(r.find(k) != r.end());
    auto rv = r[k];
    EXPECT_EQ(*v.version(), *rv.version());
    EXPECT_EQ(*v.ttlVersion(), *rv.ttlVersion());
    EXPECT_EQ(*v.originatorId(), *rv.originatorId());
    EXPECT_EQ(*v.value(), *rv.value());
  }
}

void
checkPublications(thrift::Publication& expected, thrift::Publication& actual) {
  checkKvs(*expected.keyVals(), *actual.keyVals());

  EXPECT_EQ(expected.expiredKeys()->size(), actual.expiredKeys()->size());
  auto sortedExpectedExpiredKey = *expected.expiredKeys();
  auto sortedActualExpiredKey = *actual.expiredKeys();
  std::sort(sortedExpectedExpiredKey.begin(), sortedExpectedExpiredKey.end());
  std::sort(sortedActualExpiredKey.begin(), sortedActualExpiredKey.end());
  EXPECT_EQ(sortedExpectedExpiredKey, sortedActualExpiredKey);
}

/*
 * Test Streaming scenario. We inject keys into KvStore and verify that the
 * stream is updated accordingly.
 */
CO_TEST_P(OpenrCtrlKvStoreStreamFixture, SubscribeAndGetKvStore) {
  std::string kNewEntry = "newEntry";
  std::string kEntry1 = "key1";
  std::string kEntry2 = "key2";

  std::vector<std::string> filterKeys{kEntry1, kEntry2, kNewEntry};
  thrift::KeyVals kvs({
      {kEntry1, createThriftValue(1, "node1", std::string("value1"))},
      {kEntry2, createThriftValue(1, "node1", std::string("value2"))},
  });

  co_await getOpenrCtrlClient().co_setKvStoreKeyVals(
      createKeySetParams(kvs), kSpineAreaId);

  /*
   * Get AsyncGenerator to process handler client stream response.
   * Filter to only receive publications for the keys we care about.
   */
  thrift::KeyDumpParams params;
  params.keys() = {kEntry1, kEntry2, kNewEntry};
  auto ssit = std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
      handler_, "::1", 0);
  auto client =
      ssit->newClient<apache::thrift::Client<openr::thrift::OpenrCtrlCpp>>();
  auto responseAndStream =
      client->semifuture_subscribeAndGetAreaKvStores(params, kSpineOnlySet)
          .get();

  auto gen = std::move(responseAndStream.stream).toAsyncGenerator();

  auto lUpdateExpectedDeltas =
      [&](const std::string& entry,
          const thrift::Value& val,
          std::vector<thrift::Publication>& expectedDeltas) {
        thrift::Publication p;
        p.keyVals()->insert({entry, val});
        p.area() = kSpineAreaId;
        expectedDeltas.emplace_back(p);
      };

  std::vector<thrift::Publication> expectedDeltas;

  // New key
  auto val0 = createThriftValue(1, "node1", std::string("value1"));
  kvStoreWrapper_->setKey(kSpineAreaId, kNewEntry, val0, std::nullopt);
  lUpdateExpectedDeltas(kNewEntry, val0, expectedDeltas);

  // Existing value update
  auto val1 = createThriftValue(2, "node1", std::string("value22"));
  kvStoreWrapper_->setKey(kSpineAreaId, kEntry2, val1, std::nullopt);
  lUpdateExpectedDeltas(kEntry2, val1, expectedDeltas);

  // Existing value update
  auto val2 = createThriftValue(3, "node1", std::string("value2"));
  kvStoreWrapper_->setKey(kSpineAreaId, kEntry2, val2, std::nullopt);
  lUpdateExpectedDeltas(kEntry2, val2, expectedDeltas);

  // Updating version only
  auto val3 = createThriftValue(
      3, "node1", std::string("value2"), Constants::kTtlInfinity, 100);
  kvStoreWrapper_->setKey(kSpineAreaId, kEntry2, val3, std::nullopt);
  lUpdateExpectedDeltas(kEntry2, val3, expectedDeltas);

  // Check the values from the AsyncGenerator of the client stream in order.
  for (int verifiedIdx = 0;
       verifiedIdx < static_cast<int>(expectedDeltas.size());
       ++verifiedIdx) {
    auto pub = co_await gen.next();
    CO_ASSERT_TRUE(pub.has_value());
    auto pubVal = *pub;
    checkPublications(expectedDeltas[verifiedIdx], pubVal);
  }
}

folly::coro::movable_task<void>
OpenrCtrlFixture::checkUpdateBeforeDumpReachesStream() {
  const std::string key{"race-key"};
  const auto value = createThriftValue(1, "node1", std::string("value1"));
  thrift::KeyDumpParams filter;
  filter.keys() = {key};

  /*
   * Hold the KvStore event base: the dump queues behind it. The injected
   * publication enters the KvStore updates queue directly.
   */
  folly::Baton<> kvStoreEvbHeld;
  folly::Baton<> releaseKvStoreEvb;
  kvStoreWrapper_->getKvStore()->runInEventBaseThread([&]() {
    kvStoreEvbHeld.post();
    releaseKvStoreEvb.wait();
  });
  kvStoreEvbHeld.wait();

  /*
   * The inline start returns at the first suspension point, the dump on the
   * held event base. Registration precedes it.
   */
  auto* executor = co_await folly::coro::co_current_executor;
  auto responseFuture =
      co_withExecutor(
          folly::getKeepAliveToken(executor),
          handler_->co_subscribeAndDumpKvStore(filter, kSpineOnlySet))
          .startInlineUnsafe();
  const auto numSubscribersBeforeDump = numKvStoreSubscribers();
  kvStoreWrapper_->pushToKvStoreUpdatesQueue(kSpineAreaId, {{key, value}});
  releaseKvStoreEvb.post();
  CO_ASSERT_EQ(1, numSubscribersBeforeDump);

  auto responseAndStream =
      co_await folly::coro::toTask(std::move(responseFuture));
  CO_ASSERT_EQ(1, responseAndStream.response.size());
  EXPECT_EQ(0, responseAndStream.response.front().keyVals()->count(key));

  auto gen = std::move(responseAndStream.stream)
                 .toClientStreamUnsafeDoNotUse()
                 .toAsyncGenerator();
  auto pub =
      co_await folly::coro::timeout(gen.next(), kKvStorePublicationTimeout);
  CO_ASSERT_TRUE(pub.has_value());
  auto update = *pub;
  CO_ASSERT_EQ(1, update.keyVals()->count(key));
  EXPECT_EQ(value, update.keyVals()->at(key));
}

CO_TEST_F(OpenrCtrlFixture, SubscribeAndGetAreaKvStoresUpdateBeforeDump) {
  co_await checkUpdateBeforeDumpReachesStream();
}

/*
 * With enable_ctrl_thrift_server_limits off, the admission limits do not
 * apply: the publisher path serves the stream even with limits of zero.
 */
CO_TEST_F(OpenrCtrlFixture, StreamLimitsIgnoredWithKnobOff) {
  handler_->setKvStoreStreamLimitsForTest(
      {.maxSnapshotsInFlight = 0, .maxSubscribers = 0});
  {
    auto responseAndStream =
        co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
            thrift::KeyDumpParams{}, kSpineOnlySet);
    EXPECT_EQ(1, responseAndStream.response.size());
    EXPECT_EQ(1, handler_->getNumKvStorePublishers());
    EXPECT_EQ(0, handler_->getNumKvStoreStreams());
  }
  // The server removes the publisher on a Thrift thread.
  while (numKvStoreSubscribers() != 0) {
    std::this_thread::yield();
  }
}

class OpenrCtrlStreamLimitsFixture : public OpenrCtrlFixture {
 protected:
  void
  customizeConfig(thrift::OpenrConfig& tConfig) override {
    tConfig.enable_ctrl_thrift_server_limits() = true;
  }

  // The Constants limits with the given admission limits.
  static KvStoreStreamLimits
  admissionLimits(size_t maxSnapshotsInFlight, size_t maxSubscribers) {
    return KvStoreStreamLimits{
        .maxSnapshotsInFlight = maxSnapshotsInFlight,
        .maxSubscribers = maxSubscribers,
        .maxQueueBytes = Constants::kKvStoreStreamQueueMaxBytes,
        .maxTotalBytes = Constants::kKvStoreStreamTotalMaxBytes,
        .mergeBytes = Constants::kKvStoreStreamMergeBytes,
        .mergeExitBytes = Constants::kKvStoreStreamMergeExitBytes,
        .slowClientBytes = Constants::kKvStoreStreamSlowClientBytes,
        .slowClientDuration = Constants::kKvStoreStreamSlowClientDuration};
  }
};

TEST_F(OpenrCtrlStreamLimitsFixture, FibStreamsShareAdmissionLimit) {
  std::vector<apache::thrift::ServerStream<thrift::RouteDatabaseDelta>> streams;
  streams.reserve(Constants::kFibStreamMaxSubscribers);
  for (size_t i = 0; i < Constants::kFibStreamMaxSubscribers; ++i) {
    streams.push_back(handler_->subscribeFib());
  }
  EXPECT_THROW(
      handler_->subscribeFibDetail(), apache::thrift::TrustedServerException);
  streams.clear();
  EXPECT_EQ(0, handler_->getNumFibPublishers());
  EXPECT_NO_THROW(handler_->subscribeFibDetail());
}

CO_TEST_F(OpenrCtrlStreamLimitsFixture, FibAdmissionReturnsLoadShedding) {
  std::vector<apache::thrift::ServerStream<thrift::RouteDatabaseDelta>> streams;
  streams.reserve(Constants::kFibStreamMaxSubscribers);
  for (size_t i = 0; i < Constants::kFibStreamMaxSubscribers; ++i) {
    streams.push_back(handler_->subscribeFib());
  }
  const auto rejectsBefore =
      facebook::fb303::fbData
          ->getCounterIfExists("subscribers.fib.subscribe_rejects.count")
          .value_or(0);
  auto& client = getOpenrCtrlClient();
  auto normal =
      co_await folly::coro::co_awaitTry(client.co_subscribeAndGetFib());
  CO_ASSERT_TRUE(normal.hasException<apache::thrift::TApplicationException>());
  EXPECT_EQ(
      apache::thrift::TApplicationException::LOADSHEDDING,
      normal.exception()
          .get_exception<apache::thrift::TApplicationException>()
          ->getType());
  auto detail =
      co_await folly::coro::co_awaitTry(client.co_subscribeAndGetFibDetail());
  CO_ASSERT_TRUE(detail.hasException<apache::thrift::TApplicationException>());
  EXPECT_EQ(
      apache::thrift::TApplicationException::LOADSHEDDING,
      detail.exception()
          .get_exception<apache::thrift::TApplicationException>()
          ->getType());
  EXPECT_EQ(
      rejectsBefore + 2,
      facebook::fb303::fbData->getCounter(
          "subscribers.fib.subscribe_rejects.count"));
  EXPECT_EQ(
      Constants::kFibStreamMaxSubscribers, handler_->getNumOpenFibStreams());
  EXPECT_EQ(nodeName_, co_await client.co_getMyNodeName());
}

CO_TEST_F(OpenrCtrlStreamLimitsFixture, OverflowedPausedConnectionIsReclaimed) {
  auto& healthyClient = getOpenrCtrlClient();
  folly::ScopedEventBaseThread pausedThread;
  auto* pausedEvb = pausedThread.getEventBase();
  std::unique_ptr<OpenrCtrlClient> pausedClient;
  pausedEvb->runInEventBaseThreadAndWait([&]() {
    pausedClient = std::make_unique<OpenrCtrlClient>(
        apache::thrift::RocketClientChannel::newChannel(
            folly::AsyncSocket::newSocket(
                pausedEvb, thriftServer_->getAddress())));
  });
  SCOPE_EXIT {
    pausedEvb->runInEventBaseThreadAndWait([&]() { pausedClient.reset(); });
  };
  apache::thrift::RpcOptions options;
  options.setChunkBufferSize(1);
  auto normal = co_await co_withExecutor(
      folly::getKeepAliveToken(pausedEvb),
      pausedClient->co_subscribeAndGetFib(options));
  auto detail = co_await co_withExecutor(
      folly::getKeepAliveToken(pausedEvb),
      pausedClient->co_subscribeAndGetFibDetail(options));
  auto healthy = co_await healthyClient.co_subscribeAndGetFib();
  auto healthyGen = std::move(healthy.stream).toAsyncGenerator();
  for (size_t i = 0; i < Constants::kFibStreamQueueMaxMessages + 4; ++i) {
    DecisionRouteUpdate update;
    update.mplsRoutesToDelete.insert(42);
    fibRouteUpdatesQueue_.push(std::move(update));
    CO_ASSERT_TRUE((co_await folly::coro::timeout(
                        healthyGen.next(), kKvStorePublicationTimeout))
                       .has_value());
  }
  EXPECT_EQ(1, handler_->getNumFibPublishers());
  EXPECT_EQ(0, handler_->getNumFibDetailSubscribers());
  EXPECT_EQ(3, handler_->getNumOpenFibStreams());
  handler_->closeExpiredFibConnectionsForTest(
      std::chrono::steady_clock::now() + Constants::kFibStreamCloseGracePeriod);
  auto disconnected = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          co_withExecutor(
              folly::getKeepAliveToken(pausedEvb),
              pausedClient->co_getMyNodeName()),
          kKvStorePublicationTimeout));
  CO_ASSERT_TRUE(
      disconnected
          .hasException<apache::thrift::transport::TTransportException>());
  EXPECT_EQ(nodeName_, co_await healthyClient.co_getMyNodeName());
  DecisionRouteUpdate update;
  update.mplsRoutesToDelete.insert(43);
  fibRouteUpdatesQueue_.push(std::move(update));
  auto last = co_await folly::coro::timeout(
      healthyGen.next(), kKvStorePublicationTimeout);
  CO_ASSERT_TRUE(last.has_value());
  EXPECT_EQ(std::vector<int32_t>{43}, *last->mplsRoutesToDelete());
  /* Transport closure precedes destruction of the paused server generators. */
  const auto deadline =
      std::chrono::steady_clock::now() + kKvStorePublicationTimeout;
  while (handler_->getNumOpenFibStreams() != 1 &&
         std::chrono::steady_clock::now() < deadline) {
    co_await folly::coro::sleep(std::chrono::milliseconds(10));
  }
  CO_ASSERT_EQ(1, handler_->getNumOpenFibStreams());
  auto fresh = co_await healthyClient.co_subscribeAndGetFibDetail();
  EXPECT_EQ(1, handler_->getNumFibDetailSubscribers());
}

CO_TEST_F(OpenrCtrlStreamLimitsFixture, UpdateBeforeDumpReachesQueueStream) {
  co_await checkUpdateBeforeDumpReachesStream();
  EXPECT_EQ(0, handler_->getNumKvStorePublishers());
}

/*
 * With enable_ctrl_thrift_server_limits, subscribeAndGetAreaKvStores serves the
 * stream from the Open/R-owned queue: the snapshot, then the filtered
 * updates in KvStore publication order.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, SubscribeAndGetAreaKvStoresFromQueue) {
  const std::string key1{"key1"};
  const std::string key2{"key2"};
  const auto setParams = createKeySetParams(
      {{key1, createThriftValue(1, "node1", std::string("value1"))}});
  co_await getOpenrCtrlClient().co_setKvStoreKeyVals(setParams, kSpineAreaId);
  thrift::KeyDumpParams filter;
  filter.keys() = {key1, key2};

  auto responseAndStream =
      co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
          filter, kSpineOnlySet);

  CO_ASSERT_EQ(1, responseAndStream.response.size());
  EXPECT_EQ(1, responseAndStream.response.front().keyVals()->count(key1));
  EXPECT_EQ(1, handler_->getNumKvStoreStreams());
  EXPECT_EQ(0, handler_->getNumKvStorePublishers());

  auto gen = std::move(responseAndStream.stream).toAsyncGenerator();
  const auto value2 = createThriftValue(1, "node1", std::string("value2"));
  const auto value1 = createThriftValue(2, "node1", std::string("value11"));
  kvStoreWrapper_->setKey(kSpineAreaId, key2, value2, std::nullopt);
  kvStoreWrapper_->setKey(kSpineAreaId, key1, value1, std::nullopt);
  const std::vector<std::pair<std::string, thrift::Value>> expectedUpdates{
      {key2, value2}, {key1, value1}};
  for (const auto& [key, value] : expectedUpdates) {
    auto pub =
        co_await folly::coro::timeout(gen.next(), kKvStorePublicationTimeout);
    CO_ASSERT_TRUE(pub.has_value());
    CO_ASSERT_EQ(1, pub->keyVals()->count(key));
    EXPECT_EQ(value, pub->keyVals()->at(key));
  }
}

/*
 * Above the subscriber cap, the subscribe RPC fails with LOADSHEDDING and
 * creates no subscriber. The connection keeps serving RPCs.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, SubscriberCapReturnsLoadShedding) {
  handler_->setKvStoreStreamLimitsForTest(admissionLimits(4, 0));
  auto& client = getOpenrCtrlClient();

  auto rejected =
      co_await folly::coro::co_awaitTry(client.co_subscribeAndGetAreaKvStores(
          thrift::KeyDumpParams{}, kSpineOnlySet));

  CO_ASSERT_TRUE(
      rejected.hasException<apache::thrift::TApplicationException>());
  EXPECT_EQ(
      apache::thrift::TApplicationException::LOADSHEDDING,
      rejected.exception()
          .get_exception<apache::thrift::TApplicationException>()
          ->getType());
  EXPECT_EQ(0, handler_->getNumKvStoreStreams());
  EXPECT_EQ(nodeName_, co_await client.co_getMyNodeName());
}

// The subscriber cap counts every registered stream.
CO_TEST_F(OpenrCtrlStreamLimitsFixture, SubscriberCapCountsStreams) {
  handler_->setKvStoreStreamLimitsForTest(admissionLimits(4, 2));
  auto first = co_await handler_->co_subscribeAndDumpKvStore({}, kSpineOnlySet);
  auto second =
      co_await handler_->co_subscribeAndDumpKvStore({}, kSpineOnlySet);

  auto rejected = co_await folly::coro::co_awaitTry(
      handler_->co_subscribeAndDumpKvStore({}, kSpineOnlySet));

  EXPECT_TRUE(rejected.hasException<apache::thrift::TrustedServerException>());
  EXPECT_EQ(2, handler_->getNumKvStoreStreams());
}

/*
 * The snapshot slot is taken at admission, before the KvStore dump: with a
 * gate of 1, a second subscription fails with LOADSHEDDING while the first
 * dump is still blocked on the KvStore event base. The admitted subscription
 * then completes. Both calls start before the event base is released, so a
 * gate that stops rejecting fails the assertion instead of hanging.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, SnapshotGateReturnsLoadShedding) {
  handler_->setKvStoreStreamLimitsForTest(admissionLimits(1, 16));
  folly::Baton<> kvStoreEvbHeld;
  folly::Baton<> releaseKvStoreEvb;
  kvStoreWrapper_->getKvStore()->runInEventBaseThread([&]() {
    kvStoreEvbHeld.post();
    releaseKvStoreEvb.wait();
  });
  kvStoreEvbHeld.wait();

  auto* executor = co_await folly::coro::co_current_executor;
  const auto start = [&]() {
    return co_withExecutor(
               folly::getKeepAliveToken(executor),
               handler_->co_subscribeAndDumpKvStore({}, kSpineOnlySet))
        .startInlineUnsafe();
  };
  auto [admittedFuture, rejectedFuture] = [&]() {
    SCOPE_EXIT {
      releaseKvStoreEvb.post();
    };
    // Each inline start returns at its first suspension point.
    auto admittedStart = start();
    EXPECT_EQ(1, handler_->getNumKvStoreSnapshotsInFlight());
    auto rejectedStart = start();
    return std::make_pair(std::move(admittedStart), std::move(rejectedStart));
  }();

  auto rejected = co_await folly::coro::co_awaitTry(
      folly::coro::toTask(std::move(rejectedFuture)));
  CO_ASSERT_TRUE(
      rejected.hasException<apache::thrift::TrustedServerException>());
  EXPECT_EQ(
      apache::thrift::TApplicationException::LOADSHEDDING,
      rejected.exception()
          .get_exception<apache::thrift::TrustedServerException>()
          ->toApplicationException()
          .getType());
  auto admitted = co_await folly::coro::toTask(std::move(admittedFuture));
  EXPECT_EQ(1, admitted.response.size());
  EXPECT_EQ(1, handler_->getNumKvStoreStreams());
}

/*
 * The generator's first pull releases the snapshot slot. With a gate of 1,
 * the first stream delivers an update to the Thrift client, so its generator
 * pulled; the slot is free and a second subscription is admitted.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, FirstPullReleasesSnapshotSlot) {
  handler_->setKvStoreStreamLimitsForTest(admissionLimits(1, 16));
  auto& client = getOpenrCtrlClient();
  const std::string key{"key1"};
  const auto value = createThriftValue(1, "node1", std::string("value1"));

  auto first = co_await client.co_subscribeAndGetAreaKvStores(
      thrift::KeyDumpParams{}, kSpineOnlySet);
  auto gen = std::move(first.stream).toAsyncGenerator();
  kvStoreWrapper_->setKey(kSpineAreaId, key, value, std::nullopt);
  auto pub =
      co_await folly::coro::timeout(gen.next(), kKvStorePublicationTimeout);
  CO_ASSERT_TRUE(pub.has_value());
  CO_ASSERT_EQ(1, pub->keyVals()->count(key));
  EXPECT_EQ(0, handler_->getNumKvStoreSnapshotsInFlight());

  auto second = co_await client.co_subscribeAndGetAreaKvStores(
      thrift::KeyDumpParams{}, kSpineOnlySet);
  CO_ASSERT_EQ(1, second.response.size());
  EXPECT_EQ(1, second.response.front().keyVals()->count(key));
  EXPECT_EQ(2, handler_->getNumKvStoreStreams());
}

/*
 * A stream whose queue would exceed the per-stream limit ends with an error;
 * its subscriber leaves at once and the overflow drop is counted. The client
 * grants one credit and reads nothing, so Thrift pulls at most one update
 * and two of the three reach the queue: the second one overflows it.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, QueueLimitEndsStream) {
  auto limits = admissionLimits(4, 16);
  limits.maxQueueBytes = 1;
  handler_->setKvStoreStreamLimitsForTest(limits);
  const auto dropsBefore = handler_->getNumKvStoreStreamOverflowDrops();
  const auto statBefore =
      facebook::fb303::fbData
          ->getCounterIfExists("subscribers.kvstore.overflow_drops.count")
          .value_or(0);
  apache::thrift::RpcOptions options;
  options.setChunkBufferSize(1);
  auto responseAndStream =
      co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
          options, thrift::KeyDumpParams{}, kSpineOnlySet);

  for (const auto& key : {"key1", "key2", "key3"}) {
    kvStoreWrapper_->setKey(
        kSpineAreaId,
        key,
        createThriftValue(1, "node1", std::string("value")),
        std::nullopt);
  }
  // The fan-out runs on the ctrl event base.
  while (handler_->getNumKvStoreStreamOverflowDrops() != dropsBefore + 1 ||
         handler_->getNumKvStoreStreams() != 0) {
    std::this_thread::yield();
  }
  EXPECT_EQ(
      statBefore + 1,
      facebook::fb303::fbData->getCounter(
          "subscribers.kvstore.overflow_drops.count"));

  // At most the one pulled update arrives before the error.
  auto gen = std::move(responseAndStream.stream).toAsyncGenerator();
  auto next = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(gen.next(), kKvStorePublicationTimeout));
  if (next.hasValue()) {
    CO_ASSERT_TRUE(next->has_value());
    next = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(gen.next(), kKvStorePublicationTimeout));
  }
  CO_ASSERT_TRUE(next.hasException());
  EXPECT_THAT(
      next.exception().what().toStdString(), testing::HasSubstr("queue limit"));
  EXPECT_EQ(0, handler_->getNumKvStoreSnapshotsInFlight());
}

/*
 * A queue that closes at the per-stream limit while the snapshot is built
 * ends the subscription with LOADSHEDDING: the client gets no snapshot, and
 * neither the subscriber nor its snapshot slot remains. The KvStore event
 * base is held so that both updates reach the queue before the dump runs.
 */
CO_TEST_F(
    OpenrCtrlStreamLimitsFixture,
    QueueClosedDuringSnapshotReturnsLoadShedding) {
  auto limits = admissionLimits(4, 16);
  limits.maxQueueBytes = 1;
  handler_->setKvStoreStreamLimitsForTest(limits);
  const auto dropsBefore = handler_->getNumKvStoreStreamOverflowDrops();
  const auto rejectsBefore =
      facebook::fb303::fbData
          ->getCounterIfExists(
              "subscribers.kvstore.subscribe_rejects.queue_closed.count")
          .value_or(0);
  folly::Baton<> kvStoreEvbHeld;
  folly::Baton<> releaseKvStoreEvb;
  kvStoreWrapper_->getKvStore()->runInEventBaseThread([&]() {
    kvStoreEvbHeld.post();
    releaseKvStoreEvb.wait();
  });
  kvStoreEvbHeld.wait();

  // The inline start returns at the dump, after registration.
  auto* executor = co_await folly::coro::co_current_executor;
  auto responseFuture = co_withExecutor(
                            folly::getKeepAliveToken(executor),
                            handler_->co_subscribeAndDumpKvStore(
                                thrift::KeyDumpParams{}, kSpineOnlySet))
                            .startInlineUnsafe();
  {
    SCOPE_EXIT {
      releaseKvStoreEvb.post();
    };
    CO_ASSERT_EQ(1, handler_->getNumKvStoreStreams());
    // The second update takes the non-empty queue above 1 byte.
    for (const auto& key : {"key1", "key2"}) {
      kvStoreWrapper_->pushToKvStoreUpdatesQueue(
          kSpineAreaId,
          {{key, createThriftValue(1, "node1", std::string("value"))}});
    }
    // The fan-out runs on the ctrl event base.
    while (handler_->getNumKvStoreStreamOverflowDrops() != dropsBefore + 1) {
      std::this_thread::yield();
    }
  }

  auto rejected = co_await folly::coro::co_awaitTry(
      folly::coro::toTask(std::move(responseFuture)));
  CO_ASSERT_TRUE(
      rejected.hasException<apache::thrift::TrustedServerException>());
  EXPECT_EQ(
      apache::thrift::TApplicationException::LOADSHEDDING,
      rejected.exception()
          .get_exception<apache::thrift::TrustedServerException>()
          ->toApplicationException()
          .getType());
  EXPECT_EQ(
      rejectsBefore + 1,
      facebook::fb303::fbData->getCounter(
          "subscribers.kvstore.subscribe_rejects.queue_closed.count"));
  EXPECT_EQ(0, handler_->getNumKvStoreStreams());
  EXPECT_EQ(0, handler_->getNumKvStoreSnapshotsInFlight());
}

// With the knob on, the stats timer runs until stop().
TEST_F(OpenrCtrlStreamLimitsFixture, StreamStatsTimerRunsUntilStop) {
  EXPECT_TRUE(handler_->isKvStoreStreamStatsTimerScheduledForTest());
  // The callback schedules the next check.
  handler_->runKvStoreStreamStatsTimeoutForTest();
  EXPECT_TRUE(handler_->isKvStoreStreamStatsTimerScheduledForTest());

  handler_->stop();
  EXPECT_FALSE(handler_->isKvStoreStreamStatsTimerScheduledForTest());
  // A callback already running at stop() does not reschedule.
  handler_->runKvStoreStreamStatsTimeoutForTest();
  EXPECT_FALSE(handler_->isKvStoreStreamStatsTimerScheduledForTest());
}

// With the knob off, there is no stats timer.
TEST_F(OpenrCtrlFixture, NoStreamStatsTimerWithKnobOff) {
  EXPECT_FALSE(handler_->isKvStoreStreamStatsTimerScheduledForTest());
}

/*
 * The stats timer callback reports a slow client through fb303, and the slow
 * gauge drops as soon as the stream ends. The client grants one credit and
 * reads nothing: Thrift pulls one update and the others stay queued. With a
 * threshold of 1 byte and no duration, the first check that saw the pull
 * and a queued update marks the stream slow.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, StreamStatsTimerReportsSlowClient) {
  auto limits = admissionLimits(4, 16);
  // A few updates fill a few percent of it.
  limits.maxQueueBytes = 1024;
  limits.slowClientBytes = 1;
  limits.slowClientDuration = std::chrono::seconds(0);
  handler_->setKvStoreStreamLimitsForTest(limits);
  const auto counter = [](const std::string& key) {
    return facebook::fb303::fbData->getCounterIfExists(key).value_or(0);
  };
  const auto eventsBefore =
      counter("subscribers.kvstore.slow_client_events.count");
  {
    apache::thrift::RpcOptions options;
    options.setChunkBufferSize(1);
    auto responseAndStream =
        co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
            options, thrift::KeyDumpParams{}, kSpineOnlySet);
    for (const auto& key : {"key1", "key2", "key3"}) {
      kvStoreWrapper_->setKey(
          kSpineAreaId,
          key,
          createThriftValue(1, "node1", std::string("value")),
          std::nullopt);
    }
    // The fan-out and the pull run on other threads.
    while (counter("subscribers.kvstore.slow_clients") != 1) {
      handler_->runKvStoreStreamStatsTimeoutForTest();
      std::this_thread::yield();
    }
    EXPECT_EQ(
        eventsBefore + 1,
        counter("subscribers.kvstore.slow_client_events.count"));
    EXPECT_LT(0, counter("subscribers.kvstore.queue_occupancy_pct_max"));
    EXPECT_LT(0, counter("subscribers.kvstore.queued_bytes"));
  }

  // Dropping the client stream cancels it; no further check runs.
  while (handler_->getNumKvStoreStreams() != 0) {
    std::this_thread::yield();
  }
  EXPECT_EQ(0, counter("subscribers.kvstore.slow_clients"));
}

/*
 * The client description names the peer address and the peer CN, or
 * "unknown client" without a connection.
 */
TEST(OpenrCtrlHandlerTest, DescribeRequestClient) {
  EXPECT_EQ("unknown client", OpenrCtrlHandler::describeRequestClient(nullptr));
  apache::thrift::Cpp2RequestContext noConnection(nullptr);
  EXPECT_EQ(
      "unknown client", OpenrCtrlHandler::describeRequestClient(&noConnection));

  const folly::SocketAddress address("::1", 41234);
  apache::thrift::Cpp2ConnContext connContext(&address);
  apache::thrift::Cpp2RequestContext requestContext(&connContext);
  EXPECT_EQ(
      "[::1]:41234 (no peer CN)",
      OpenrCtrlHandler::describeRequestClient(&requestContext));

  // Without a peer address, the connection holds an uninitialized one.
  apache::thrift::Cpp2ConnContext noAddress;
  apache::thrift::Cpp2RequestContext noAddressRequest(&noAddress);
  EXPECT_EQ(
      "unknown address (no peer CN)",
      OpenrCtrlHandler::describeRequestClient(&noAddressRequest));
}

// Handler shutdown ends each queue stream with "publisher terminated".
CO_TEST_F(OpenrCtrlStreamLimitsFixture, StopEndsQueueStreams) {
  auto responseAndStream =
      co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
          thrift::KeyDumpParams{}, kSpineOnlySet);
  auto gen = std::move(responseAndStream.stream).toAsyncGenerator();

  handler_->stop();

  auto next = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(gen.next(), kKvStorePublicationTimeout));
  CO_ASSERT_TRUE(next.hasException());
  EXPECT_THAT(
      next.exception().what().toStdString(),
      testing::HasSubstr("publisher terminated"));
}

// A client cancel ends the queue stream and removes its subscriber.
CO_TEST_F(OpenrCtrlStreamLimitsFixture, CancelRemovesQueueStream) {
  auto responseAndStream =
      co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
          thrift::KeyDumpParams{}, kSpineOnlySet);
  auto subscription =
      std::move(responseAndStream.stream)
          .subscribeExTry(folly::getEventBaseKeepAlive(), [](auto&&) {});
  EXPECT_EQ(1, handler_->getNumKvStoreStreams());

  subscription.cancel();
  co_await folly::coro::toTask(std::move(subscription).futureJoin());

  // The server ends the generator on a Thrift thread.
  while (handler_->getNumKvStoreStreams() != 0) {
    std::this_thread::yield();
  }
  EXPECT_EQ(0, handler_->getNumKvStorePublishers());
}

/*
 * An admitted queue stream that Thrift never starts, as when the KvStore dump
 * throws after admission, removes its subscriber and releases its snapshot
 * slot when the stream is destroyed. The KvStore dump does not fail on an
 * unknown area (it skips it), so the test drops the stream that
 * co_subscribeAndDumpKvStore() returns, as unwinding does.
 */
CO_TEST_F(
    OpenrCtrlStreamLimitsFixture, UnreturnedQueueStreamRemovesSubscriber) {
  {
    auto responseAndStream =
        co_await handler_->co_subscribeAndDumpKvStore({}, kSpineOnlySet);
    EXPECT_EQ(1, handler_->getNumKvStoreStreams());
    EXPECT_EQ(1, handler_->getNumKvStoreSnapshotsInFlight());
  }
  EXPECT_EQ(0, handler_->getNumKvStoreStreams());
  EXPECT_EQ(0, handler_->getNumKvStoreSnapshotsInFlight());
}

/*
 * A subscription that arrives after stop() fails with "publisher terminated"
 * and opens no stream.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, SubscribeAfterStopFails) {
  handler_->stop();

  auto result = co_await folly::coro::co_awaitTry(
      getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
          thrift::KeyDumpParams{}, kSpineOnlySet));

  CO_ASSERT_TRUE(result.hasException());
  EXPECT_THAT(
      result.exception().what().toStdString(),
      testing::HasSubstr("publisher terminated"));
  EXPECT_EQ(0, handler_->getNumKvStoreStreams());
  EXPECT_EQ(0, handler_->getNumOpenKvStoreStreams());
  EXPECT_TRUE(
      handler_->waitForKvStoreStreamsToEnd(std::chrono::milliseconds(0)));
}

/*
 * A subscription admitted before stop() whose dump finishes after stop()
 * fails with "publisher terminated" and opens no stream: its client might
 * grant no credit, and the open stream would keep the server from stopping.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, StopDuringDumpFailsSubscription) {
  folly::Baton<> kvStoreEvbHeld;
  folly::Baton<> releaseKvStoreEvb;
  kvStoreWrapper_->getKvStore()->runInEventBaseThread([&]() {
    kvStoreEvbHeld.post();
    releaseKvStoreEvb.wait();
  });
  kvStoreEvbHeld.wait();
  auto* executor = co_await folly::coro::co_current_executor;
  // The inline start returns at the dump on the held event base.
  auto responseFuture =
      co_withExecutor(
          folly::getKeepAliveToken(executor),
          handler_->co_subscribeAndDumpKvStore({}, kSpineOnlySet))
          .startInlineUnsafe();
  const auto openBeforeStop = handler_->getNumOpenKvStoreStreams();

  handler_->stop();
  releaseKvStoreEvb.post();
  auto result = co_await folly::coro::co_awaitTry(
      folly::coro::toTask(std::move(responseFuture)));

  EXPECT_EQ(1, openBeforeStop);
  CO_ASSERT_TRUE(result.hasException<std::runtime_error>());
  EXPECT_THAT(
      result.exception().what().toStdString(),
      testing::HasSubstr("publisher terminated"));
  EXPECT_EQ(0, handler_->getNumOpenKvStoreStreams());
  EXPECT_TRUE(
      handler_->waitForKvStoreStreamsToEnd(std::chrono::milliseconds(0)));
}

/*
 * The single-area subscribe RPCs fail on a node with three areas and leave
 * no subscriber behind.
 */
CO_TEST_F(OpenrCtrlFixture, SubscribeAndGetKvStoreRequiresSingleArea) {
  const thrift::KeyDumpParams filter;
  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_subscribeAndGetKvStoreFiltered(filter),
      apache::thrift::TApplicationException);
  CO_ASSERT_THROW(
      co_await getOpenrCtrlClient().co_subscribeAndGetKvStore(),
      apache::thrift::TApplicationException);

  EXPECT_EQ(0, handler_->getNumKvStorePublishers());
}

/*
 * A stream that Thrift stopped pulling stays open after stop(). Its client
 * reads nothing, so the writes fill the socket, pass the send quota, and
 * Thrift pauses the stream; its queue then overflows and leaves the registry
 * while the stream stays open. endCtrlStreams() closes the connection,
 * which ends the stream, and the server then stops at once. A second
 * subscriber sees only a last small key: when it arrives, the fan-out has
 * handled every earlier publication.
 */
CO_TEST_F(OpenrCtrlStreamLimitsFixture, EndCtrlStreamsEndsPausedStream) {
  constexpr size_t kValueBytes{1024 * 1024};
  // More than the socket buffers and the 32 MiB per-stream limit take.
  constexpr int kNumPublications{80};
  auto server = std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
      handler_, "::1", 0, [](apache::thrift::ThriftServer& thriftServer) {
        thriftServer.setEgressBufferBackpressureThreshold(
            Constants::kKvStoreStreamSendQuotaBytes);
      });
  folly::ScopedEventBaseThread clientThread;
  auto* clientEvb = clientThread.getEventBase();
  std::unique_ptr<OpenrCtrlClient> client;
  std::optional<apache::thrift::ResponseAndClientBufferedStream<
      std::vector<thrift::Publication>,
      thrift::Publication>>
      subscription;
  folly::Baton<> releaseClientEvb;
  SCOPE_EXIT {
    releaseClientEvb.post();
    clientEvb->runInEventBaseThreadAndWait([&]() {
      subscription.reset();
      client.reset();
    });
  };
  clientEvb->runInEventBaseThreadAndWait([&]() {
    client = std::make_unique<OpenrCtrlClient>(
        apache::thrift::RocketClientChannel::newChannel(
            folly::AsyncSocket::newSocket(clientEvb, server->getAddress())));
  });
  subscription.emplace(
      co_await co_withExecutor(
          folly::getKeepAliveToken(clientEvb),
          client->co_subscribeAndGetAreaKvStores(
              thrift::KeyDumpParams{}, kSpineOnlySet)));
  const std::string lastKey{"zz-last"};
  thrift::KeyDumpParams lastKeyFilter;
  lastKeyFilter.keys() = {lastKey};
  auto lastKeyGen =
      (co_await getOpenrCtrlClient().co_subscribeAndGetAreaKvStores(
           lastKeyFilter, kSpineOnlySet))
          .stream.toAsyncGenerator();

  // The client stops reading: its event base waits.
  folly::Baton<> clientEvbHeld;
  clientEvb->runInEventBaseThread([&]() {
    clientEvbHeld.post();
    releaseClientEvb.wait();
  });
  clientEvbHeld.wait();
  const auto value =
      createThriftValue(1, "node1", std::string(kValueBytes, 'v'));
  for (int i = 0; i < kNumPublications; ++i) {
    kvStoreWrapper_->pushToKvStoreUpdatesQueue(
        kSpineAreaId, {{fmt::format("key{}", i), value}});
  }
  kvStoreWrapper_->pushToKvStoreUpdatesQueue(
      kSpineAreaId,
      {{lastKey, createThriftValue(1, "node1", std::string("last"))}});
  auto lastPub = co_await folly::coro::timeout(
      lastKeyGen.next(), kKvStorePublicationTimeout);
  CO_ASSERT_TRUE(lastPub.has_value());
  CO_ASSERT_EQ(1, lastPub->keyVals()->count(lastKey));
  // Thrift stopped pulling: the queue grew to the per-stream limit.
  CO_ASSERT_EQ(1, handler_->getNumKvStoreStreamOverflowDrops());
  EXPECT_EQ(1, handler_->getNumKvStoreStreams());
  EXPECT_EQ(2, handler_->getNumOpenKvStoreStreams());

  handler_->stop();
  EXPECT_FALSE(
      handler_->waitForKvStoreStreamsToEnd(std::chrono::milliseconds(200)));

  endCtrlStreams(*handler_, {&server->getThriftServer()});

  EXPECT_TRUE(handler_->waitForKvStoreStreamsToEnd(std::chrono::seconds(5)));
  EXPECT_EQ(0, handler_->getNumOpenKvStoreStreams());
  const auto stopStart = std::chrono::steady_clock::now();
  server.reset();
  EXPECT_LT(
      std::chrono::steady_clock::now() - stopStart, std::chrono::seconds(4));
}

int
main(int argc, char* argv[]) {
  // Parse command line flags
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  FLAGS_logtostderr = true;

  // Run the tests
  return RUN_ALL_TESTS();
}
