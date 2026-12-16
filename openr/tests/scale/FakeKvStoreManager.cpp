/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/FakeKvStoreManager.h>

#include <filesystem>

#include <fmt/format.h>
#include <folly/logging/xlog.h>

#include <openr/tests/scale/KvStoreThriftInjector.h>

namespace openr {

namespace {

std::shared_ptr<wangle::SSLContextConfig>
makeServerSslConfig(const FakeKvStoreTls& tls) {
  auto sslConfig = std::make_shared<wangle::SSLContextConfig>();
  sslConfig->setCertificate(tls.certPath, tls.keyPath, "");
  sslConfig->clientCAFiles = {tls.caPath};
  sslConfig->clientVerification =
      folly::SSLContext::VerifyClientCertificate::ALWAYS;
  sslConfig->eccCurveName = tls.eccCurveName;
  // Thrift's Rocket transport requires an ALPN
  sslConfig->setNextProtocols(
      **apache::thrift::ThriftServer::defaultNextProtocols());
  sslConfig->isDefault = true;
  return sslConfig;
}

} // namespace

FakeKvStoreManager::FakeKvStoreManager(
    uint16_t basePort, size_t ioThreads, std::optional<FakeKvStoreTls> tls)
    : basePort_{basePort},
      nextPort_{basePort},
      ioPool_{std::make_shared<folly::IOThreadPoolExecutor>(ioThreads)},
      threadManager_{
          apache::thrift::concurrency::ThreadManager::newSimpleThreadManager(
              ioThreads)},
      tls_{std::move(tls)},
      sslConfig_{tls_ ? makeServerSslConfig(*tls_) : nullptr} {
  threadManager_->start();
  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Created with basePort={}, ioThreads={}, cpuThreads={}, tls={}",
      basePort_,
      ioThreads,
      ioThreads,
      tls_ ? fmt::format("cert {}, CA {}", tls_->certPath, tls_->caPath)
           : "off");
}

std::shared_ptr<apache::thrift::ThriftServer>
FakeKvStoreManager::makeServer(
    std::shared_ptr<FakeKvStoreHandler> handler, uint16_t port) const {
  auto server = std::make_shared<apache::thrift::ThriftServer>();
  server->setInterface(std::move(handler));
  server->setPort(port);
  server->setIOThreadPool(ioPool_);
  server->setThreadManager(threadManager_);
  if (sslConfig_) {
    server->setSSLPolicy(apache::thrift::SSLPolicy::REQUIRED);
    server->setSSLConfig(sslConfig_);
  }
  return server;
}

void
FakeKvStoreManager::checkTlsFiles() const {
  if (!tls_) {
    return;
  }
  for (const auto& path : {tls_->certPath, tls_->keyPath, tls_->caPath}) {
    if (!std::filesystem::exists(path)) {
      throw std::runtime_error(
          fmt::format("FakeKvStore TLS file not found: {}", path));
    }
  }
}

FakeKvStoreManager::~FakeKvStoreManager() {
  if (running_) {
    stop();
  }
}

uint16_t
FakeKvStoreManager::addNeighbor(
    const std::string& neighborName,
    thrift::KeyVals kvStore,
    const std::string& area) {
  if (running_) {
    throw std::runtime_error("Cannot add neighbors after servers have started");
  }

  if (servers_.find(neighborName) != servers_.end()) {
    throw std::runtime_error(
        fmt::format("Neighbor '{}' already exists", neighborName));
  }

  uint16_t port = nextPort_++;

  NeighborServer ns;
  ns.neighborName = neighborName;
  ns.area = area;
  ns.port = port;
  ns.handler = std::make_shared<FakeKvStoreHandler>(
      neighborName, std::move(kvStore), area);

  ns.server = makeServer(ns.handler, port);

  servers_.emplace(neighborName, std::move(ns));

  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Added neighbor '{}' area '{}' on port {}",
      neighborName,
      area,
      port);

  return port;
}

uint16_t
FakeKvStoreManager::addNeighbor(
    const std::string& neighborName,
    std::shared_ptr<const thrift::KeyVals> sharedKvStore,
    const std::string& area) {
  if (running_) {
    throw std::runtime_error("Cannot add neighbors after servers have started");
  }

  if (servers_.find(neighborName) != servers_.end()) {
    throw std::runtime_error(
        fmt::format("Neighbor '{}' already exists", neighborName));
  }

  uint16_t port = nextPort_++;

  NeighborServer ns;
  ns.neighborName = neighborName;
  ns.area = area;
  ns.port = port;
  ns.handler = std::make_shared<FakeKvStoreHandler>(
      neighborName, std::move(sharedKvStore), area);

  ns.server = makeServer(ns.handler, port);

  servers_.emplace(neighborName, std::move(ns));

  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Added neighbor '{}' area '{}' on port {} (shared/COW)",
      neighborName,
      area,
      port);

  return port;
}

void
FakeKvStoreManager::start() {
  if (running_) {
    XLOG(WARN, "[FAKE-KVSTORE-MGR] Already running");
    return;
  }

  checkTlsFiles();

  XLOGF(INFO, "[FAKE-KVSTORE-MGR] Starting {} servers...", servers_.size());

  for (auto& [name, ns] : servers_) {
    ns.serverThread = std::make_unique<std::thread>([&ns]() {
      XLOGF(
          INFO,
          "[FAKE-KVSTORE-MGR] Server for '{}' starting on port {}",
          ns.neighborName,
          ns.port);
      try {
        ns.server->serve();
      } catch (const std::exception& ex) {
        XLOGF(
            ERR,
            "[FAKE-KVSTORE-MGR] Server for '{}' on port {} terminated: {}",
            ns.neighborName,
            ns.port,
            ex.what());
        return;
      }
      XLOGF(
          INFO, "[FAKE-KVSTORE-MGR] Server for '{}' stopped", ns.neighborName);
    });
  }

  running_ = true;

  /*
   * Give servers time to bind. With many servers (256+), 100ms is
   * insufficient — increase proportionally.
   */
  auto bindDelayMs = std::max<size_t>(500, servers_.size() * 5);
  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Waiting {}ms for {} servers to bind...",
      bindDelayMs,
      servers_.size());
  std::this_thread::sleep_for(std::chrono::milliseconds(bindDelayMs));

  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] All {} servers started (ports {}-{})",
      servers_.size(),
      basePort_,
      nextPort_ - 1);
}

void
FakeKvStoreManager::stop() {
  if (!running_) {
    return;
  }

  XLOG(INFO, "[FAKE-KVSTORE-MGR] Stopping all servers...");

  for (auto& [name, ns] : servers_) {
    ns.handler->cancelHeldReplies();
    if (ns.server) {
      ns.server->stop();
    }
  }

  for (auto& [name, ns] : servers_) {
    if (ns.serverThread && ns.serverThread->joinable()) {
      ns.serverThread->join();
    }
  }

  running_ = false;
  XLOG(INFO, "[FAKE-KVSTORE-MGR] All servers stopped");
}

uint16_t
FakeKvStoreManager::getPort(const std::string& neighborName) const {
  auto it = servers_.find(neighborName);
  if (it == servers_.end()) {
    throw std::runtime_error(
        fmt::format("Neighbor '{}' not found", neighborName));
  }
  return it->second.port;
}

uint16_t
FakeKvStoreManager::getBoundPort(const std::string& neighborName) const {
  auto it = servers_.find(neighborName);
  if (it == servers_.end()) {
    throw std::runtime_error(
        fmt::format("Neighbor '{}' not found", neighborName));
  }
  return it->second.server->getAddress().getPort();
}

const std::string&
FakeKvStoreManager::getNeighborArea(const std::string& neighborName) const {
  auto it = servers_.find(neighborName);
  if (it == servers_.end()) {
    throw std::runtime_error(
        fmt::format("Neighbor '{}' not found", neighborName));
  }
  return it->second.area;
}

void
FakeKvStoreManager::updateNeighborKvStore(
    const std::string& neighborName, thrift::KeyVals kvStore) {
  auto it = servers_.find(neighborName);
  if (it == servers_.end()) {
    throw std::runtime_error(
        fmt::format("Neighbor '{}' not found", neighborName));
  }
  it->second.handler->updateKvStore(std::move(kvStore));
}

std::shared_ptr<FakeKvStoreHandler>
FakeKvStoreManager::getHandler(const std::string& neighborName) {
  auto it = servers_.find(neighborName);
  if (it == servers_.end()) {
    return nullptr;
  }
  return it->second.handler;
}

void
FakeKvStoreManager::propagateKeyUpdate(
    const std::string& key, thrift::Value value, const std::string& area) {
  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Propagating key '{}' (version={}) in area '{}'",
      key,
      *value.version(),
      area);

  std::unordered_map<
      const thrift::KeyVals*,
      std::shared_ptr<const thrift::KeyVals>>
      sharedUpdates;
  for (auto& [name, ns] : servers_) {
    if (ns.area != area) {
      continue;
    }
    auto currentShared = ns.handler->getSharedStore();
    if (currentShared) {
      auto it = sharedUpdates.find(currentShared.get());
      if (it == sharedUpdates.end()) {
        auto updated = std::make_shared<thrift::KeyVals>(*currentShared);
        (*updated)[key] = value;
        sharedUpdates[currentShared.get()] = std::move(updated);
      }
      ns.handler->resetToShared(sharedUpdates[currentShared.get()]);
    } else {
      ns.handler->updateKey(key, value);
    }
  }
}

void
FakeKvStoreManager::propagateKeyUpdates(
    const thrift::KeyVals& keyVals, const std::string& area) {
  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Propagating {} key updates in area '{}'",
      keyVals.size(),
      area);

  std::unordered_map<
      const thrift::KeyVals*,
      std::shared_ptr<const thrift::KeyVals>>
      sharedUpdates;
  for (auto& [name, ns] : servers_) {
    if (ns.area != area) {
      continue;
    }
    auto currentShared = ns.handler->getSharedStore();
    if (currentShared) {
      auto it = sharedUpdates.find(currentShared.get());
      if (it == sharedUpdates.end()) {
        auto updated = std::make_shared<thrift::KeyVals>(*currentShared);
        for (const auto& [key, value] : keyVals) {
          (*updated)[key] = value;
        }
        sharedUpdates[currentShared.get()] = std::move(updated);
      }
      ns.handler->resetToShared(sharedUpdates[currentShared.get()]);
      continue;
    }
    for (const auto& [key, value] : keyVals) {
      ns.handler->updateKey(key, value);
    }
  }
}

int64_t
FakeKvStoreManager::getNextVersion(const std::string& key) {
  auto it = keyVersions_.find(key);
  if (it == keyVersions_.end()) {
    keyVersions_[key] = 2;
    return 2;
  }
  return ++it->second;
}

void
FakeKvStoreManager::simulateLinkFlap(
    const std::string& routerName,
    const std::string& adjName,
    const Topology& topology,
    bool linkUp) {
  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Simulating link flap: {} <-> {} (linkUp={})",
      routerName,
      adjName,
      linkUp);

  const auto& router = topology.getRouter(routerName);
  int64_t version = getNextVersion(fmt::format("adj:{}", routerName));

  std::pair<std::string, thrift::Value> kv;
  if (linkUp) {
    kv = KvStoreDataBuilder::buildAdjKeyValue(router, topology, version);
  } else {
    kv = KvStoreDataBuilder::buildAdjKeyValueWithLinkDown(
        router, topology, adjName, version);
  }

  propagateKeyUpdate(kv.first, std::move(kv.second), router.area);
}

void
FakeKvStoreManager::simulateNodeRemoval(
    const std::string& routerName,
    std::optional<int64_t> version,
    const std::string& area) {
  XLOGF(INFO, "[FAKE-KVSTORE-MGR] Simulating node removal: {}", routerName);

  const int64_t v = version.has_value()
      ? *version
      : getNextVersion(fmt::format("adj:{}", routerName));
  auto [key, value] =
      KvStoreDataBuilder::buildRemovedNodeAdjKeyValue(routerName, v, area);

  propagateKeyUpdate(key, std::move(value), area);
}

void
FakeKvStoreManager::simulateNodeOverload(
    const std::string& routerName, const Topology& topology) {
  XLOGF(INFO, "[FAKE-KVSTORE-MGR] Simulating node overload: {}", routerName);

  const auto& router = topology.getRouter(routerName);
  int64_t version = getNextVersion(fmt::format("adj:{}", routerName));
  auto [key, value] =
      KvStoreDataBuilder::buildOverloadedAdjKeyValue(router, topology, version);

  propagateKeyUpdate(key, std::move(value), router.area);
}

void
FakeKvStoreManager::updateTopology(
    const Topology& newTopology,
    const std::vector<std::string>& neighborNames,
    int32_t numFakeKeysPerNode) {
  XLOGF(
      INFO,
      "[FAKE-KVSTORE-MGR] Updating topology for {} neighbors",
      neighborNames.size());

  /*
   * Build one immutable store per area and hand each neighbor the store for
   * its own area, so same-area neighbors keep COW sharing and no neighbor ever
   * serves another area's keys. A single-area topology yields one bucket, so
   * every neighbor shares it exactly as before.
   */
  auto byArea = KvStoreThriftInjector::buildKeyValsByArea(
      newTopology, numFakeKeysPerNode);
  std::map<std::string, std::shared_ptr<const thrift::KeyVals>> sharedByArea;
  for (auto& [area, keyVals] : byArea) {
    sharedByArea[area] =
        std::make_shared<const thrift::KeyVals>(std::move(keyVals));
  }

  /*
   * One immutable empty bucket reused for any neighbor whose area produced no
   * keys, so the loop preserves COW sharing instead of allocating per neighbor.
   */
  static const auto kEmpty = std::make_shared<const thrift::KeyVals>();
  for (const auto& name : neighborNames) {
    auto it = servers_.find(name);
    if (it == servers_.end()) {
      continue;
    }
    auto sharedIt = sharedByArea.find(it->second.area);
    it->second.handler->resetToShared(
        sharedIt != sharedByArea.end() ? sharedIt->second : kEmpty);
  }
}

std::vector<std::string>
FakeKvStoreManager::getNeighborNames() const {
  std::vector<std::string> names;
  names.reserve(servers_.size());
  for (const auto& [name, _] : servers_) {
    names.push_back(name);
  }
  return names;
}

} // namespace openr
