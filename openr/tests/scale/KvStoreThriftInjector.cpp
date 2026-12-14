/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/KvStoreThriftInjector.h>

#include <algorithm>
#include <stdexcept>

#include <fmt/format.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Constants.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>

namespace openr {

KvStoreThriftInjector::KvStoreThriftInjector(
    const std::string& dutHost, uint16_t dutPort)
    : dutHost_(dutHost), dutPort_(dutPort) {
  evb_ = std::make_unique<folly::EventBase>();
}

KvStoreThriftInjector::~KvStoreThriftInjector() {
  disconnect();
}

bool
KvStoreThriftInjector::connect() {
  if (connected_) {
    return true;
  }

  try {
    XLOGF(
        INFO,
        "[KVSTORE-INJECTOR] Connecting to DUT at {}:{}...",
        dutHost_,
        dutPort_);

    auto socket = folly::AsyncSocket::newSocket(
        evb_.get(), dutHost_, dutPort_, 5000 /* connect timeout ms */);

    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));

    client_ = std::make_unique<apache::thrift::Client<thrift::OpenrCtrl>>(
        std::move(channel));

    connected_ = true;
    XLOG(INFO, "[KVSTORE-INJECTOR] Connected to DUT successfully");
    return true;
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to connect to DUT: {}",
        e.what());
    return false;
  }
}

void
KvStoreThriftInjector::disconnect() {
  if (client_) {
    client_.reset();
  }
  connected_ = false;
}

bool
KvStoreThriftInjector::isConnected() const {
  return connected_;
}

thrift::AdjacencyDatabase
KvStoreThriftInjector::buildAdjacencyDatabase(
    const VirtualRouter& router, const Topology& topology) {
  std::vector<thrift::Adjacency> adjs;

  for (const auto& adj : router.adjacencies) {
    if (!adj.isUp) {
      continue;
    }

    const auto& neighbor = topology.getRouter(adj.remoteRouterName);

    adjs.push_back(createThriftAdjacency(
        adj.remoteRouterName,
        adj.localIfName,
        fmt::format("fe80::{:x}", static_cast<uint16_t>(neighbor.nodeId)),
        fmt::format(
            "10.0.{}.{}",
            (neighbor.nodeId >> 8) & 0xff,
            neighbor.nodeId & 0xff),
        adj.metric,
        static_cast<int32_t>(neighbor.nodeLabel),
        false,
        adj.metric * 100,
        10000,
        1,
        adj.remoteIfName));
  }

  return createAdjDb(
      router.nodeName,
      adjs,
      static_cast<int32_t>(router.nodeLabel),
      router.isOverloaded,
      router.area);
}

std::pair<std::string, thrift::Value>
KvStoreThriftInjector::createAdjKeyValue(
    const VirtualRouter& router, const Topology& topology, int64_t version) {
  return createAdjKeyValue(buildAdjacencyDatabase(router, topology), version);
}

std::pair<std::string, thrift::Value>
KvStoreThriftInjector::createAdjKeyValue(
    const thrift::AdjacencyDatabase& adjDb, int64_t version) {
  apache::thrift::CompactSerializer serializer;
  const auto& node = *adjDb.thisNodeName();
  std::string key = fmt::format("adj:{}", node);

  return std::make_pair(
      key,
      createThriftValue(
          version,
          node,
          writeThriftObjStr(adjDb, serializer),
          Constants::kTtlInfinity,
          0,
          0));
}

std::vector<std::pair<std::string, thrift::Value>>
KvStoreThriftInjector::createPrefixKeyValues(
    const VirtualRouter& router, int64_t version) {
  std::vector<std::pair<std::string, thrift::Value>> keyValues;
  apache::thrift::CompactSerializer serializer;

  for (const auto& prefixEntry : router.advertisedPrefixes) {
    auto [prefixKey, prefixDb] =
        createPrefixKeyAndDb(router.nodeName, prefixEntry, router.area);

    keyValues.emplace_back(
        prefixKey.getPrefixKeyV2(),
        createThriftValue(
            version,
            router.nodeName,
            writeThriftObjStr(prefixDb, serializer),
            Constants::kTtlInfinity,
            0,
            0));
  }

  return keyValues;
}

std::vector<std::pair<std::string, thrift::Value>>
KvStoreThriftInjector::createFakeKeyValues(
    const VirtualRouter& router, int32_t numKeys, int64_t version) {
  std::vector<std::pair<std::string, thrift::Value>> keyValues;

  for (int32_t i = 0; i < numKeys; ++i) {
    std::string key = fmt::format("fakekeys{}:{}", i, router.nodeName);
    std::string payload = fmt::format("fake-data-{}-{}", router.nodeName, i);

    keyValues.emplace_back(
        std::move(key),
        createThriftValue(
            version,
            router.nodeName,
            std::move(payload),
            Constants::kTtlInfinity,
            0,
            0));
  }

  return keyValues;
}

KvStoreThriftInjector::KeyValsByArea
KvStoreThriftInjector::buildKeyValsByArea(
    const Topology& topology, int32_t numFakeKeysPerNode) {
  auto byArea = buildFakeKeyValsByArea(topology, numFakeKeysPerNode, 1);

  for (const auto& [nodeName, router] : topology.routers) {
    auto [key, value] = createAdjKeyValue(router, topology);
    byArea[router.area].emplace(std::move(key), std::move(value));
  }

  for (const auto& [nodeName, router] : topology.routers) {
    auto prefixKvs = createPrefixKeyValues(router);
    for (auto& [key, value] : prefixKvs) {
      byArea[router.area].emplace(std::move(key), std::move(value));
    }
  }

  return byArea;
}

KvStoreThriftInjector::KeyValsByArea
KvStoreThriftInjector::buildFakeKeyValsByArea(
    const Topology& topology, int32_t numFakeKeysPerNode, int64_t version) {
  if (numFakeKeysPerNode <= 0) {
    return {};
  }

  KeyValsByArea byArea;
  for (const auto& [_, router] : topology.routers) {
    auto& values = byArea[router.area];
    for (auto& [key, value] :
         createFakeKeyValues(router, numFakeKeysPerNode, version)) {
      values.emplace(std::move(key), std::move(value));
    }
  }
  return byArea;
}

void
KvStoreThriftInjector::retainConfiguredAreas(
    KeyValsByArea& keyValsByArea, const std::vector<std::string>& areas) {
  if (areas.size() < 2) {
    return;
  }
  // The DUT's placeholder router can generate fake keys for the default area.
  // Only the explicitly configured areas belong to a multi-area run.
  std::erase_if(keyValsByArea, [&](const auto& entry) {
    return std::find(areas.begin(), areas.end(), entry.first) == areas.end();
  });
}

thrift::KeyVals
KvStoreThriftInjector::buildKeyVals(
    const Topology& topology, int32_t numFakeKeysPerNode) {
  thrift::KeyVals keyVals;
  /*
   * Flatten the per-area buckets into one map. Keys are unique by construction
   * (adj:<node>, prefix, and fakekeys<i>:<node> all embed the node name, and
   * replication namespaces node names per area as <area>-<node>), so no key
   * collides across routers or areas and the flatten order does not matter. The
   * map key is const, so it is copied, not moved.
   */
  for (auto& [area, areaKeyVals] :
       buildKeyValsByArea(topology, numFakeKeysPerNode)) {
    for (auto& [key, value] : areaKeyVals) {
      keyVals.emplace(key, std::move(value));
    }
  }
  return keyVals;
}

size_t
KvStoreThriftInjector::injectTopology(
    const Topology& topology, const std::string& areaName) {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return 0;
  }

  XLOGF(
      INFO,
      "[KVSTORE-INJECTOR] Injecting topology: {} routers, {} adjacencies, {} prefixes",
      topology.getRouterCount(),
      topology.getTotalAdjacencyCount(),
      topology.getTotalPrefixCount());

  auto keyVals = buildKeyVals(topology);
  size_t keyCount = keyVals.size();

  XLOGF(
      INFO,
      "[KVSTORE-INJECTOR] Built {} key-value pairs, sending to area '{}'...",
      keyCount,
      areaName);

  thrift::KeySetParams params;
  params.keyVals() = std::move(keyVals);

  try {
    auto startTime = std::chrono::steady_clock::now();
    client_->sync_setKvStoreKeyVals(params, areaName);
    auto endTime = std::chrono::steady_clock::now();
    auto durationMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                          endTime - startTime)
                          .count();

    XLOGF(
        INFO,
        "[KVSTORE-INJECTOR] SUCCESS: Injected {} keys in {} ms ({} keys/sec)",
        keyCount,
        durationMs,
        durationMs > 0 ? (keyCount * 1000 / durationMs) : keyCount);
    return keyCount;
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to inject topology: {}",
        e.what());
    return 0;
  }
}

size_t
KvStoreThriftInjector::injectKeyVals(
    const thrift::KeyVals& keyVals, const std::string& areaName) {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return 0;
  }

  size_t keyCount = keyVals.size();
  XLOGF(
      INFO,
      "[KVSTORE-INJECTOR] Injecting {} pre-built key-value pairs to area '{}'...",
      keyCount,
      areaName);

  thrift::KeySetParams params;
  params.keyVals() = keyVals;

  try {
    auto startTime = std::chrono::steady_clock::now();
    client_->sync_setKvStoreKeyVals(params, areaName);
    auto endTime = std::chrono::steady_clock::now();
    auto durationMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                          endTime - startTime)
                          .count();

    XLOGF(
        INFO,
        "[KVSTORE-INJECTOR] SUCCESS: Injected {} keys in {} ms ({} keys/sec)",
        keyCount,
        durationMs,
        durationMs > 0 ? (keyCount * 1000 / durationMs) : keyCount);
    return keyCount;
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to inject key-values: {}",
        e.what());
    return 0;
  }
}

void
KvStoreThriftInjector::injectAdjacencyUpdate(
    const VirtualRouter& router,
    const Topology& topology,
    int64_t version,
    const std::string& areaName) {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return;
  }

  auto [key, value] = createAdjKeyValue(router, topology, version);

  thrift::KeyVals keyVals;
  keyVals.emplace(std::move(key), std::move(value));

  thrift::KeySetParams params;
  params.keyVals() = std::move(keyVals);

  try {
    client_->sync_setKvStoreKeyVals(params, areaName);
    XLOGF(
        INFO,
        "[KVSTORE-INJECTOR] Adjacency update: {} (version={})",
        router.nodeName,
        version);
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to inject adjacency update for {}: {}",
        router.nodeName,
        e.what());
  }
}

void
KvStoreThriftInjector::removeNode(
    const std::string& nodeName, int64_t version, const std::string& areaName) {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return;
  }

  XLOGF(
      INFO,
      "[KVSTORE-INJECTOR] Removing node {} (simulating failure)",
      nodeName);

  thrift::AdjacencyDatabase adjDb;
  adjDb.thisNodeName() = nodeName;
  adjDb.isOverloaded() = true;
  adjDb.adjacencies() = {};
  adjDb.nodeLabel() = 0;
  adjDb.area() = areaName;

  apache::thrift::CompactSerializer serializer;
  auto adjDbStr = writeThriftObjStr(adjDb, serializer);

  thrift::Value value;
  value.version() = version;
  value.originatorId() = nodeName;
  value.value() = std::move(adjDbStr);
  value.ttl() = 300000;
  value.ttlVersion() = 1;

  std::string key = fmt::format("adj:{}", nodeName);

  thrift::KeyVals keyVals;
  keyVals.emplace(std::move(key), std::move(value));

  thrift::KeySetParams params;
  params.keyVals() = std::move(keyVals);

  try {
    client_->sync_setKvStoreKeyVals(params, areaName);
    XLOGF(INFO, "[KVSTORE-INJECTOR] SUCCESS: Removed node {}", nodeName);
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to remove node {}: {}",
        nodeName,
        e.what());
  }
}

std::optional<int64_t>
KvStoreThriftInjector::getKeyVersion(
    const std::string& key, const std::string& area) {
  if (!isConnected()) {
    throw std::runtime_error("DUT KvStore is disconnected");
  }
  thrift::Publication pub;
  client_->sync_getKvStoreKeyValsArea(pub, {key}, area);
  const auto it = pub.keyVals()->find(key);
  if (it == pub.keyVals()->end()) {
    return std::nullopt;
  }
  return *it->second.version();
}

void
KvStoreThriftInjector::setKey(
    const std::string& key,
    const thrift::Value& value,
    const std::string& area) {
  if (!isConnected()) {
    throw std::runtime_error("DUT KvStore is disconnected");
  }
  thrift::KeySetParams params;
  params.keyVals()->emplace(key, value);
  thrift::SetKeyValsResult result;
  client_->sync_setKvStoreKeyValues(result, params, area);
  if (const auto it = result.noMergeReasons()->find(key);
      it != result.noMergeReasons()->end()) {
    throw std::runtime_error(
        fmt::format(
            "DUT rejected KvStore version {} for {} (reason {})",
            *value.version(),
            key,
            static_cast<int>(it->second)));
  }
}

thrift::Publication
KvStoreThriftInjector::getKeys(
    const std::string& keyPrefix, const std::string& areaName) {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return thrift::Publication{};
  }

  thrift::KeyDumpParams filter;
  filter.keys() = {keyPrefix};

  try {
    thrift::Publication pub;
    client_->sync_getKvStoreKeyValsFilteredArea(pub, filter, areaName);
    XLOGF(
        DBG1,
        "[KVSTORE-INJECTOR] Got {} keys matching prefix '{}'",
        pub.keyVals()->size(),
        keyPrefix);
    return pub;
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to get keys with prefix '{}': {}",
        keyPrefix,
        e.what());
    return thrift::Publication{};
  }
}

std::map<std::string, thrift::KeyVals>
KvStoreThriftInjector::getKeysByArea(
    const std::vector<std::string>& areas, const std::string& keyPrefix) {
  std::map<std::string, thrift::KeyVals> byArea;
  for (const auto& area : areas) {
    auto pub = getKeys(keyPrefix, area);
    byArea[area] = std::move(pub.keyVals().value());
  }
  return byArea;
}

std::map<std::string, thrift::AdjacencyDatabase>
KvStoreThriftInjector::getAdjacencyDatabases(const std::string& areaName) {
  std::map<std::string, thrift::AdjacencyDatabase> result;

  auto pub = getKeys("adj:", areaName);

  apache::thrift::CompactSerializer serializer;
  for (const auto& [key, value] : *pub.keyVals()) {
    if (!value.value().has_value()) {
      continue;
    }

    try {
      auto adjDb = readThriftObjStr<thrift::AdjacencyDatabase>(
          value.value().value(), serializer);
      auto nodeName = *adjDb.thisNodeName();
      result.emplace(nodeName, std::move(adjDb));
    } catch (const std::exception& e) {
      XLOGF(
          WARN,
          "Failed to parse adjacency database for key {}: {}",
          key,
          e.what());
    }
  }

  return result;
}

thrift::RouteDatabase
KvStoreThriftInjector::getRouteDatabase(const std::string& /* nodeName */) {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return thrift::RouteDatabase{};
  }

  try {
    thrift::RouteDatabase routeDb;
    client_->sync_getRouteDb(routeDb);
    XLOGF(
        INFO,
        "[KVSTORE-INJECTOR] Route database: {} unicast routes, {} MPLS routes",
        routeDb.unicastRoutes()->size(),
        routeDb.mplsRoutes()->size());
    return routeDb;
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to get route database: {}",
        e.what());
    return thrift::RouteDatabase{};
  }
}

std::string
KvStoreThriftInjector::getDutNodeName() {
  if (!connected_) {
    XLOG(ERR, "[KVSTORE-INJECTOR] ERROR: Not connected to DUT");
    return "";
  }

  try {
    std::string nodeName;
    client_->sync_getMyNodeName(nodeName);
    XLOGF(INFO, "[KVSTORE-INJECTOR] DUT node name: {}", nodeName);
    return nodeName;
  } catch (const std::exception& e) {
    XLOGF(
        ERR,
        "[KVSTORE-INJECTOR] ERROR: Failed to get DUT node name: {}",
        e.what());
    return "";
  }
}

} // namespace openr
