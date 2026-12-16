/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/Session.h>

#include <algorithm>
#include <limits>
#include <map>
#include <optional>
#include <stdexcept>
#include <utility>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/tests/scale/AreaVerification.h>
#include <openr/tests/scale/DutPatcher.h>
#include <openr/tests/scale/KvStoreDataBuilder.h>
#include <openr/tests/scale/NetInterfaceUtils.h>
#include <openr/tests/scale/SparkNeighborDistribution.h>
#include <openr/tests/scale/TopologyFactory.h>

#include <fmt/format.h>

namespace openr {
namespace {

thrift::FakePeerKeyError
fakePeerKeyError(const thrift::FakePeerKey& key, const std::string& reason) {
  thrift::FakePeerKeyError error;
  error.message() = fmt::format(
      "Fake peer '{}' in area '{}' key '{}': {}",
      key.peerName().value(),
      key.area().value(),
      key.key().value(),
      reason);
  return error;
}

} // namespace

namespace {

constexpr int kFakeKvStoreIoThreads = 32;

/*
 * Thread-pool size for background link-flap workers. A flap occupies one thread
 * for its whole duration, so this caps the number of concurrent flaps; beyond
 * it, additional flaps queue. Plenty for the single-operator scale harness.
 */
constexpr size_t kFlapThreads = 8;

/*
 * Throws thrift::SetupError if any topology-independent field of
 * ScaleTestConfig required by the Session runtime is unset. All scale knobs and
 * side-effecting bools are optional in the IDL so the server can distinguish
 * "unset" from zero/false and reject both. Topology-specific fields (type,
 * node counts, ecmpWidth, ...) are validated by createScaleTopology().
 */
void
validateConfig(const thrift::ScaleTestConfig& cfg) {
  auto fail = [](std::string msg) {
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
    se.message() = std::move(msg);
    throw se;
  };
  const auto& d = *cfg.dut();
  if (!d.host().has_value() || d.host()->empty()) {
    fail("DutConnection.host must be set and non-empty");
  }
  /*
   * dut.port has an IDL default so it is always present; reject obviously
   * invalid values defensively.
   */
  if (*cfg.dut()->port() <= 0) {
    fail(
        fmt::format(
            "DutConnection.port must be positive (got {})",
            *cfg.dut()->port()));
  }
  // dutRole steers how start() patches the DUT into the built topology.
  if (!cfg.topology()->dutRole().has_value()) {
    fail("TopologyConfig.dutRole must be set");
  }
  const auto& inj = *cfg.injection();
  if (!inj.injectTopology().has_value()) {
    fail("InjectionConfig.injectTopology must be set");
  }
  if (!inj.simulateNeighbors().has_value()) {
    fail("InjectionConfig.simulateNeighbors must be set");
  }
  if (!inj.enableFakeKvStore().has_value()) {
    fail("InjectionConfig.enableFakeKvStore must be set");
  }
}

thrift::LinkRef
nodePair(const std::string& a, const std::string& b) {
  thrift::LinkRef ref;
  ref.localNode() = a;
  ref.remoteNode() = b;
  return ref;
}

void
requireLinkInterface(const thrift::LinkRef& ref) {
  if (!ref.localIfName().has_value() && !ref.remoteIfName().has_value()) {
    thrift::UnknownAdjacencyError error;
    error.message() = "An exact link requires an endpoint interface";
    throw error;
  }
}

/*
 * Validates the runtime config then builds the topology via the
 * createScaleTopology seam (implementation selected per build).
 */
Topology
validateAndBuildTopology(const thrift::ScaleTestConfig& cfg) {
  validateConfig(cfg);
  auto topo = createScaleTopology(cfg);
  /*
   * Multi-area: replicate the base topology into each named area. With < 2
   * areas the topology is returned unchanged (single-area default).
   */
  auto areas = cfg.topology()->areas();
  if (areas.has_value() && areas->size() >= 2) {
    topo = TopologyGenerator::replicateAcrossAreas(topo, *areas);
  }
  return topo;
}

std::optional<FakeKvStoreTls>
fakeKvStoreTls(const thrift::ScaleTestConfig& cfg) {
  const auto& injection = *cfg.injection();
  if (!injection.fakeKvStoreTls().has_value()) {
    return std::nullopt;
  }
  const auto& tls = *injection.fakeKvStoreTls();
  const auto& certPath = *tls.certPath();
  const auto& keyPath = *tls.keyPath();
  return FakeKvStoreTls{
      .certPath = certPath,
      .keyPath = keyPath.empty() ? certPath : keyPath,
      .caPath = *tls.caPath(),
      .eccCurveName = *tls.eccCurveName(),
  };
}

} // namespace

Session::Session(const thrift::ScaleTestConfig& cfg, int basePortOverride)
    : config_(cfg),
      topology_(validateAndBuildTopology(cfg)),
      startedAt_(std::chrono::steady_clock::now()),
      injector_(
          std::make_unique<KvStoreThriftInjector>(
              *cfg.dut()->host(), static_cast<uint16_t>(*cfg.dut()->port()))),
      dutMonitor_(
          std::make_shared<DutMonitor>(
              *cfg.dut()->host(), static_cast<uint16_t>(*cfg.dut()->port()))),
      kvManager_(
          /*
           * Matches legacy ScaleTestServer.cpp: kvManager is only useful when
           * SparkFaker is also active (the simulated neighbors drive the
           * per-neighbor KvStore servers).
           */
          (cfg.injection()->enableFakeKvStore().value_or(false) &&
           cfg.injection()->simulateNeighbors().value_or(false))
              ? std::make_unique<FakeKvStoreManager>(
                    static_cast<uint16_t>(
                        basePortOverride > 0
                            ? basePortOverride
                            : cfg.injection()->fakeKvStoreBasePort().value_or(
                                  0)),
                    /*ioThreads=*/kFakeKvStoreIoThreads,
                    fakeKvStoreTls(cfg))
              : nullptr),
      sparkIo_(
          cfg.injection()->simulateNeighbors().value_or(false)
              ? std::make_shared<RealSparkIo>()
              : nullptr),
      sparkFaker_(
          sparkIo_ ? std::make_shared<SparkFaker>(
                         std::static_pointer_cast<SparkIoInterface>(sparkIo_))
                   : nullptr),
      scheduler_(std::make_unique<folly::FunctionScheduler>()) {}

Session::~Session() {
  /*
   * Stop and join any background flap workers BEFORE the runtime members
   * (injector_/kvManager_/sparkFaker_) are destroyed, so an in-flight flap can
   * never touch freed state. flapCv_ wakes workers parked in their inter-toggle
   * wait immediately; join() then waits for all running flap tasks to finish.
   */
  {
    std::lock_guard<std::mutex> g(flapMutex_);
    flapStop_ = true;
  }
  flapCv_.notify_all();
  if (flapExecutor_) {
    flapExecutor_->join();
  }
}

void
Session::start() {
  validateSparkInterfaces();
  connectToDut();
  const auto dutNeighborNames = patchDut();
  if (kvManager_) {
    setupFakeKvStore(dutNeighborNames);
  }
  if (sparkFaker_) {
    setupSparkFaker(dutNeighborNames);
  }
  injectInitialTopology();
  maybeStartFakeKeyBump();
}

void
Session::validateSparkInterfaces() const {
  /*
   * Validate injection config early so misconfiguration fails fast, before any
   * network I/O.
   */
  if (sparkFaker_ &&
      (!config_.injection()->interfaces().has_value() ||
       config_.injection()->interfaces()->empty())) {
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
    se.message() = "simulateNeighbors=true requires at least one interface";
    throw se;
  }
}

void
Session::connectToDut() {
  auto failDutUnreachable = [&](std::string detail) {
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::DUT_UNREACHABLE;
    se.message() = fmt::format(
        "DUT unreachable ({}:{}): {}",
        *config_.dut()->host(),
        *config_.dut()->port(),
        detail);
    throw se;
  };

  /*
   * KvStoreThriftInjector::connect() and DutMonitor::connect() both return
   * false on failure; some lower-level paths may also throw.
   */
  bool ok = false;
  std::string failMsg;
  try {
    ok = injector_->connect() && dutMonitor_->connect();
  } catch (const std::exception& ex) {
    failMsg = ex.what();
  }
  if (!ok) {
    failDutUnreachable(
        failMsg.empty() ? "connect() returned false"
                        : fmt::format("connect() threw: {}", failMsg));
  }
  dutNodeName_ = injector_->getDutNodeName();
  if (dutNodeName_.empty()) {
    failDutUnreachable("getDutNodeName() returned empty after connect");
  }
  XLOGF(INFO, "[Session] Connected to DUT: {}", dutNodeName_);
}

std::vector<std::string>
Session::patchDut() {
  /*
   * Patch the DUT into topology_. This is the only mutation of topology_ in the
   * Session lifecycle.
   */
  const bool dutIsSpine =
      (*config_.topology()->dutRole() == thrift::DutRole::SPINE);
  if (!dutIsSpine) {
    DutPatcher::stripReplacedLeaf(topology_);
  }
  auto dutNeighborNames = DutPatcher::buildDutNeighborNames(config_);
  DutPatcher::patchDutIntoTopology(
      topology_,
      dutNodeName_,
      dutNeighborNames,
      config_.injection()->interfaces().value_or(std::vector<std::string>{}));
  XLOGF(
      INFO,
      "[Session] topology_: {} routers, {} adjacencies after DUT patch",
      topology_.getRouterCount(),
      topology_.getTotalAdjacencyCount());

  /*
   * Multi-area: confirm the DUT patch produced a genuine ABR that bridges every
   * requested area. When neighbors are simulated, each requested area should
   * have border nodes peering with the DUT, so a DUT bridging fewer areas than
   * requested means the multi-area setup is broken (some area would silently
   * run without the DUT) — fail fast. Inject-only runs add no neighbor->DUT
   * adjacencies, so ABR-ness cannot be proven from the topology there; only
   * log.
   */
  auto areas = config_.topology()->areas();
  if (areas.has_value() && areas->size() >= 2) {
    const auto proof = proveAbr(topology_, dutNodeName_);
    std::string perArea;
    for (const auto& [area, count] : proof.neighborsPerArea) {
      perArea +=
          fmt::format("{}{}={}", perArea.empty() ? "" : ", ", area, count);
    }
    XLOGF(
        INFO,
        "[Session] DUT {} bridges {} area(s) [{}]",
        dutNodeName_,
        proof.areas.size(),
        perArea);
    if (sparkFaker_ && proof.areas.size() < areas->size()) {
      thrift::SetupError se;
      se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
      se.message() = fmt::format(
          "multi-area run requested {} areas but DUT {} bridges only {} "
          "(DUT-as-ABR patch did not connect the DUT into every area)",
          areas->size(),
          dutNodeName_,
          proof.areas.size());
      throw se;
    }
  }
  return dutNeighborNames;
}

void
Session::setupFakeKvStore(const std::vector<std::string>& dutNeighborNames) {
  /*
   * The fake KvStore neighbor set must match the simulated topology: every DUT
   * neighbor (from buildDutNeighborNames, which uses the BBF leaf-N / spine-N
   * naming scheme) must be a real router in topology_. Generic topologies
   * (fabric/ring/grid) name nodes differently, so a topology-type vs.
   * neighbor-scheme mismatch would otherwise spin up phantom servers for nodes
   * that patchDutIntoTopology already WARN-skipped. Fail loudly here. Thrown
   * before the try below so it surfaces as TOPOLOGY_INVALID rather than being
   * remapped to INTERNAL.
   */
  if (auto missing = DutPatcher::missingNeighbors(topology_, dutNeighborNames);
      !missing.empty()) {
    std::string joined;
    for (const auto& name : missing) {
      if (!joined.empty()) {
        joined += ", ";
      }
      joined += name;
    }
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
    se.message() = fmt::format(
        "FakeKvStoreManager: {} DUT neighbor(s) absent from topology type "
        "'{}' (neighbor-name scheme mismatch): {}",
        missing.size(),
        *config_.topology()->type(),
        joined);
    throw se;
  }

  /*
   * One per-neighbor Thrift server backed by shared immutable KV data. The
   * catch only handles synchronous failures (e.g. addNeighbor throwing);
   * per-neighbor port-bind happens in threads inside
   * FakeKvStoreManager::start() and is logged there, not surfaced here.
   */
  try {
    /*
     * Build one immutable store per area and give each neighbor the store for
     * its own area, so a neighbor never serves another area's keys. A
     * single-area topology yields one bucket (area "0") shared by all
     * neighbors, identical to the legacy single-store path.
     *
     * LinkMonitor owns adj:<dut> on the real DUT; injecting it from the test
     * side would conflict with the DUT's own writes, so drop it from every
     * area bucket.
     */
    auto byArea = KvStoreThriftInjector::buildKeyValsByArea(
        topology_, config_.injection()->numFakeKeysPerNode().value_or(0));
    const auto dutAdjKey = fmt::format("adj:{}", dutNodeName_);
    std::map<std::string, std::shared_ptr<const thrift::KeyVals>> sharedByArea;
    for (auto& [area, keyVals] : byArea) {
      keyVals.erase(dutAdjKey);
      sharedByArea[area] =
          std::make_shared<const thrift::KeyVals>(std::move(keyVals));
    }
    /*
     * One immutable empty bucket reused for any neighbor whose area produced no
     * keys, so the per-neighbor loop never allocates a fresh shared_ptr.
     */
    static const auto kEmpty = std::make_shared<const thrift::KeyVals>();
    for (const auto& name : dutNeighborNames) {
      const auto& nbrArea = topology_.getRouter(name).area;
      auto it = sharedByArea.find(nbrArea);
      if (it == sharedByArea.end()) {
        /*
         * buildKeyValsByArea buckets every router's area, so a DUT neighbor's
         * area should always be present. Falling back to an empty store means
         * the topology and injector disagree on areas -- surface it rather than
         * silently serving nothing.
         */
        XLOGF(
            WARN,
            "[Session] neighbor '{}' area '{}' has no injector bucket; serving empty store",
            name,
            nbrArea);
      }
      kvManager_->addNeighbor(
          name, it != sharedByArea.end() ? it->second : kEmpty, nbrArea);
    }
    kvManager_->start();
  } catch (const std::exception& ex) {
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::INTERNAL;
    se.message() =
        fmt::format("FakeKvStoreManager setup failed: {}", ex.what());
    throw se;
  }
  XLOGF(
      INFO,
      "[Session] FakeKvStoreManager started with {} neighbors",
      kvManager_->getNeighborCount());
}

void
Session::setupSparkFaker(const std::vector<std::string>& dutNeighborNames) {
  /*
   * SparkFaker: send real UDP Spark packets so the DUT believes it has live
   * neighbors, then delegate the neighbor->interface distribution to
   * distributeSparkNeighbors().
   *
   * Every configured interface MUST be usable (resolvable ifIndex + a
   * link-local source address); we fail hard rather than skipping unusable
   * ones. This keeps the Spark distribution on the exact same interface set
   * that DutPatcher::patchDutIntoTopology used for the neighbor->DUT
   * adjacencies — otherwise the injected topology and the real Spark packets
   * would disagree on which interface each neighbor lives on. It also avoids
   * silently starting SparkFaker with a degraded interface set.
   */

  /*
   * Every simulated neighbor is looked up via getRouter below. When
   * enableFakeKvStore is off, setupFakeKvStore (which runs the same check) is
   * skipped, so validate here too -- surface a structured TOPOLOGY_INVALID
   * rather than an unstructured getRouter throw on a neighbor/topology
   * mismatch.
   */
  if (auto missing = DutPatcher::missingNeighbors(topology_, dutNeighborNames);
      !missing.empty()) {
    std::string joined;
    for (const auto& name : missing) {
      if (!joined.empty()) {
        joined += ", ";
      }
      joined += name;
    }
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
    se.message() = fmt::format(
        "SparkFaker: {} DUT neighbor(s) absent from topology type '{}' "
        "(neighbor-name scheme mismatch): {}",
        missing.size(),
        *config_.topology()->type(),
        joined);
    throw se;
  }

  std::vector<UsableInterface> usable;
  usable.reserve(config_.injection()->interfaces()->size());
  for (const auto& ifName : *config_.injection()->interfaces()) {
    const int ifIndex = resolveIfIndex(ifName);
    if (ifIndex < 0) {
      thrift::SetupError se;
      se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
      se.message() = fmt::format(
          "Interface {} not found (no ifIndex) — cannot simulate neighbors",
          ifName);
      throw se;
    }
    auto addrs = lookupLinkLocalAddrs(ifName);
    if (addrs.empty()) {
      thrift::SetupError se;
      se.reason() = thrift::SetupErrorReason::TOPOLOGY_INVALID;
      se.message() = fmt::format(
          "Interface {} has no link-local address — cannot simulate neighbors",
          ifName);
      throw se;
    }
    usable.push_back(
        {ifName, ifIndex, addrs.front(), resolveNeighborIpv4Addr(ifName)});
  }

  for (const auto& iface : usable) {
    sparkIo_->addInterface(iface.ifName, iface.ifIndex);
  }
  for (const auto& placement :
       distributeSparkNeighbors(usable, dutNeighborNames)) {
    sparkFaker_->addNeighbor(
        placement.neighborName,
        placement.neighborIfName,
        placement.hostIfIndex,
        placement.v6Addr,
        placement.hostIfName,
        placement.hostIfIndex,
        placement.v4Addr);
    if (kvManager_) {
      sparkFaker_->setNeighborCtrlPort(
          placement.neighborName, kvManager_->getPort(placement.neighborName));
    }
    /*
     * Advertise the neighbor's area in its Spark handshake so the DUT forms the
     * adjacency in the matching area. Single-area neighbors carry area "0".
     */
    sparkFaker_->setNeighborArea(
        placement.neighborName,
        topology_.getRouter(placement.neighborName).area);
  }
  sparkIo_->startReceiving();
  /*
   * RealSparkIo::startReceiving() logs and skips interfaces whose receive
   * socket fails to bind / join multicast, so a positive neighbor count alone
   * does not mean the DUT is reachable. Require one started receiver per unique
   * host ifIndex; otherwise the simulated neighbors would be silently
   * nonfunctional.
   */
  std::set<int> expectedIfIndexes;
  for (const auto& iface : usable) {
    expectedIfIndexes.insert(iface.ifIndex);
  }
  if (const size_t started = sparkIo_->numActiveReceivers();
      started < expectedIfIndexes.size()) {
    thrift::SetupError se;
    se.reason() = thrift::SetupErrorReason::INTERNAL;
    se.message() = fmt::format(
        "SparkFaker: only {} of {} interface receive sockets started "
        "(bind/multicast-join failure — see [REAL-SPARK-IO] logs)",
        started,
        expectedIfIndexes.size());
    throw se;
  }
  sparkFaker_->start();
  XLOGF(
      INFO,
      "[Session] SparkFaker started with {} neighbors across {} interfaces",
      sparkFaker_->getNeighborCount(),
      usable.size());
}

void
Session::injectInitialTopology() {
  /*
   * Initial bulk topology injection into the DUT's KvStore. The DUT's own adj
   * key is owned by LinkMonitor and must be omitted.
   */
  if (*config_.injection()->injectTopology()) {
    try {
      /*
       * Bucket keys by area so a multi-area topology is injected with one
       * setKvStoreKeyVals RPC per area. A single-area topology yields one
       * bucket (area "0"), identical to the legacy single-RPC injection.
       */
      auto keyValsByArea = KvStoreThriftInjector::buildKeyValsByArea(
          topology_, config_.injection()->numFakeKeysPerNode().value_or(0));
      if (const auto areas = config_.topology()->areas(); areas.has_value()) {
        KvStoreThriftInjector::retainConfiguredAreas(keyValsByArea, *areas);
      }
      /*
       * LinkMonitor owns adj:<dut> on the real DUT; drop it from every area
       * bucket so the test side never conflicts with the DUT's own writes.
       */
      const auto dutAdjKey = fmt::format("adj:{}", dutNodeName_);
      size_t expected = 0;
      size_t injected = 0;
      size_t injectedAreas = 0;
      for (auto& [area, keyVals] : keyValsByArea) {
        keyVals.erase(dutAdjKey);
        /*
         * Drop areas whose only key was the DUT's own adj key (nothing to
         * send) so the logged area count reflects real injectKeyVals RPCs.
         */
        if (keyVals.empty()) {
          continue;
        }
        const size_t want = keyVals.size();
        expected += want;
        const size_t got = injector_->injectKeyVals(keyVals, area);
        injected += got;
        ++injectedAreas;
        if (got < want) {
          /*
           * A short write means the DUT is disconnected or the RPC is failing;
           * stop hammering it with the remaining areas. The injected !=
           * expected check below then throws against the first failing area.
           */
          break;
        }
      }
      /*
       * injectKeyVals() returns a short count (it does NOT throw) when the DUT
       * is disconnected or the setKvStoreKeyVals RPC fails, so the catch below
       * is not enough on its own. Treat a short write as an explicit failure
       * rather than letting start() report a healthy session whose DUT never
       * received the initial topology.
       */
      if (injected != expected) {
        thrift::SetupError se;
        se.reason() = thrift::SetupErrorReason::INJECTION_FAILED;
        se.message() = fmt::format(
            "Topology injection incomplete: injected {} of {} keys into DUT "
            "KvStore (DUT disconnected or setKvStoreKeyVals RPC failed)",
            injected,
            expected);
        throw se;
      }
      XLOGF(
          INFO,
          "[Session] Injected {} keys into DUT KvStore across {} area(s)",
          injected,
          injectedAreas);
    } catch (const thrift::SetupError&) {
      throw; // already classified; don't re-wrap as a generic failure
    } catch (const std::exception& ex) {
      thrift::SetupError se;
      se.reason() = thrift::SetupErrorReason::INJECTION_FAILED;
      se.message() = fmt::format("Topology injection failed: {}", ex.what());
      throw se;
    }
  }
}

std::vector<std::string>
Session::listNodesUnlocked() const {
  std::vector<std::string> out;
  out.reserve(topology_.routers.size());
  for (const auto& [name, _] : topology_.routers) {
    if (name != dutNodeName_) {
      out.push_back(name);
    }
  }
  return out;
}

std::vector<std::string>
Session::listNodes() const {
  std::lock_guard<std::mutex> g(mutationMutex_);
  return listNodesUnlocked();
}

int64_t
Session::advertisePrefix(
    const std::string& node,
    const std::string& area,
    const thrift::PrefixEntry& prefix) {
  return publishPrefix(node, area, prefix, /*withdraw=*/false);
}

int64_t
Session::withdrawPrefix(
    const std::string& node,
    const std::string& area,
    const thrift::IpPrefix& prefix) {
  return publishPrefix(
      node, area, createPrefixEntry(prefix), /*withdraw=*/true);
}

int64_t
Session::publishPrefix(
    const std::string& node,
    const std::string& area,
    thrift::PrefixEntry prefix,
    bool withdraw) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  const auto router = topology_.routers.find(node);
  if (node == dutNodeName_ || router == topology_.routers.end()) {
    thrift::UnknownNodeError error;
    error.message() = fmt::format("Unknown synthetic node: {}", node);
    throw error;
  }
  if (area != router->second.area) {
    thrift::PrefixMutationError error;
    error.message() = fmt::format(
        "Synthetic node {} is in area '{}', not '{}'",
        node,
        router->second.area,
        area);
    throw error;
  }

  try {
    const auto& ipPrefix = *prefix.prefix();
    const auto length = *ipPrefix.prefixLength();
    const auto addrSize = ipPrefix.prefixAddress()->addr()->size();
    if ((addrSize != 4 && addrSize != 16) || length < 0 ||
        static_cast<size_t>(length) > 8 * addrSize) {
      throw std::invalid_argument("Invalid IP prefix");
    }
    const auto network = toIPNetwork(ipPrefix);
    prefix.prefix() = toIpPrefix(network);
    const auto key = PrefixKey(node, network, area).getPrefixKeyV2();
    const auto currentVersion = injector_->getKeyVersion(key, area).value_or(0);
    auto& attemptedVersion = prefixVersions_[key];
    const auto latestVersion =
        std::max({int64_t{1}, attemptedVersion, currentVersion});
    if (latestVersion == std::numeric_limits<int64_t>::max()) {
      throw std::overflow_error("KvStore version exhausted");
    }
    // Keep the attempted version even if the RPC fails after the DUT applies
    // it.
    attemptedVersion = latestVersion + 1;
    const auto value =
        createPrefixKeyValue(node, attemptedVersion, prefix, area, withdraw)
            .second;
    injector_->setKey(key, value, area);
    if (kvManager_) {
      kvManager_->propagateKeyUpdate(key, value, area);
    }
    return attemptedVersion;
  } catch (const std::exception& ex) {
    thrift::PrefixMutationError error;
    error.message() = fmt::format(
        "Prefix mutation for {} in area '{}': {}", node, area, ex.what());
    throw error;
  }
}

std::shared_ptr<FakeKvStoreHandler>
Session::findFakePeerForKey(const thrift::FakePeerKey& key) {
  if (key.key()->empty()) {
    throw fakePeerKeyError(key, "Expected a simulated peer and nonempty key");
  }
  return findFakePeer(key.peerName().value(), key.area().value());
}

std::shared_ptr<FakeKvStoreHandler>
Session::findFakePeer(const std::string& peerName, const std::string& area) {
  auto peer = kvManager_ ? kvManager_->getHandler(peerName) : nullptr;
  if (!peer || peer->getArea() != area) {
    thrift::FakePeerKeyError error;
    error.message() =
        fmt::format("Fake peer '{}' unavailable in area '{}'", peerName, area);
    throw error;
  }
  return peer;
}

void
Session::seedFakePeerKey(const thrift::FakePeerKey& key, thrift::Value value) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  auto peer = findFakePeerForKey(key);
  try {
    peer->seedKey(key.key().value(), std::move(value));
  } catch (const std::invalid_argument& error) {
    throw fakePeerKeyError(key, error.what());
  }
}

void
Session::refreshFakePeerKey(
    const thrift::FakePeerKey& key, const thrift::FakePeerTtlRefresh& refresh) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  auto peer = findFakePeerForKey(key);
  try {
    peer->refreshKeyTtl(
        key.key().value(), refresh.ttl().value(), refresh.ttlVersion().value());
  } catch (const std::invalid_argument& error) {
    throw fakePeerKeyError(key, error.what());
  }
}

void
Session::expireFakePeerKey(const thrift::FakePeerKey& key) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  findFakePeerForKey(key)->removeKey(key.key().value());
}

void
Session::armFakePeerReply(
    const thrift::FakePeerKvStoreAction& action,
    thrift::FakePeerKvStoreReply reply) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  auto peer = findFakePeer(action.peerName().value(), action.area().value());
  try {
    peer->armReply(action, reply);
  } catch (const std::invalid_argument& ex) {
    thrift::FakePeerKeyError error;
    error.message() = ex.what();
    throw error;
  }
}

void
Session::releaseFakePeerReply(const thrift::FakePeerKvStoreAction& action) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  auto peer = findFakePeer(action.peerName().value(), action.area().value());
  try {
    peer->releaseReply(action);
  } catch (const std::invalid_argument& ex) {
    thrift::FakePeerKeyError error;
    error.message() = ex.what();
    throw error;
  }
}

std::vector<thrift::FakePeerKvStoreRequest>
Session::getFakePeerRequests(
    const std::string& peerName, const std::string& area) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  return findFakePeer(peerName, area)->getRequests();
}

void
Session::downNode(const std::string& name) {
  std::lock_guard<std::mutex> g(mutationMutex_);

  /*
   * The downNode/upNode IDL only declares UnknownNodeError and NotRunningError,
   * so UnknownNodeError is deliberately overloaded below to also mean "node is
   * known but cannot be acted on" (it is the DUT, or it is already in the
   * requested state). The message disambiguates; add a dedicated NodeStateError
   * to the IDL if clients ever need to distinguish these programmatically.
   */
  if (name == dutNodeName_) {
    thrift::UnknownNodeError e;
    e.message() = "cannot manipulate the DUT directly";
    throw e;
  }
  if (topology_.routers.count(name) == 0) {
    thrift::UnknownNodeError e;
    e.message() = fmt::format("Unknown node: {}", name);
    throw e;
  }
  if (downedNodes_.count(name)) {
    thrift::UnknownNodeError e;
    e.message() = fmt::format("Node {} is already down", name);
    throw e;
  }

  /*
   * Operator downLink() intent persists across a node flap: we do NOT clear
   * incident downedLinks_ entries here. While the node is down they are hidden
   * from getStatus() (subsumed by the downed node); when the node is restored,
   * upNode() rebuilds its adjacencies with the still-downed links omitted.
   */

  if (sparkFaker_ && sparkFaker_->failNeighbor(name)) {
    XLOGF(INFO, "[CMD] Spark: failed neighbor {}", name);
  }

  const int64_t removeVersion = cmdVersion_.fetch_add(1) + 1;

  /*
   * Remove the downed node's own adj DB. Pass removeVersion so the fake KvStore
   * removal shares cmdVersion_ with the matching upNode restore; otherwise the
   * two would run on separate version streams and a later removal could lose
   * KvStore version arbitration on repeated down/up flaps.
   */
  const auto& downedRouter = topology_.getRouter(name);
  if (kvManager_) {
    kvManager_->simulateNodeRemoval(name, removeVersion, downedRouter.area);
  }
  if (injector_ && injector_->isConnected()) {
    injector_->removeNode(name, removeVersion, downedRouter.area);
  }
  XLOGF(INFO, "[CMD] KvStore: removed adj:{}", name);

  downedNodes_.insert(name);
  const auto keyValsByArea =
      buildAdjacencyKeyVals(activeNeighbors(downedRouter));
  propagateKeyVals(keyValsByArea);
  injectKeyVals(keyValsByArea);
  XLOGF(INFO, "[CMD] {} is now DOWN", name);
}

void
Session::upNode(const std::string& name) {
  std::lock_guard<std::mutex> g(mutationMutex_);

  /*
   * UnknownNodeError is overloaded for DUT / wrong-state cases here too; see
   * the rationale in downNode().
   */
  if (name == dutNodeName_) {
    thrift::UnknownNodeError e;
    e.message() = "cannot manipulate the DUT directly";
    throw e;
  }
  if (topology_.routers.count(name) == 0) {
    thrift::UnknownNodeError e;
    e.message() = fmt::format("Unknown node: {}", name);
    throw e;
  }
  if (!downedNodes_.count(name)) {
    thrift::UnknownNodeError e;
    e.message() = fmt::format("Node {} is not down", name);
    throw e;
  }

  if (sparkFaker_ && sparkFaker_->recoverNeighbor(name)) {
    XLOGF(INFO, "[CMD] Spark: recovered neighbor {}", name);
  }

  downedNodes_.erase(name);
  auto nodes = activeNeighbors(topology_.getRouter(name));
  nodes.insert(name);
  const auto keyValsByArea = buildAdjacencyKeyVals(nodes);
  propagateKeyVals(keyValsByArea);
  injectKeyVals(keyValsByArea);
  XLOGF(INFO, "[CMD] {} is now UP", name);
}

Session::LinkKey
Session::makeLinkKey(LinkEndpoint local, LinkEndpoint remote) {
  if (remote < local) {
    std::swap(local, remote);
  }
  return {std::move(local), std::move(remote)};
}

thrift::LinkRef
Session::linkRef(const LinkKey& key, bool includeInterfaces) {
  const auto& [local, remote] = key;
  auto ref = nodePair(local.node, remote.node);
  if (includeInterfaces) {
    ref.localIfName() = local.ifName;
    ref.remoteIfName() = remote.ifName;
  }
  return ref;
}

std::set<Session::LinkKey>
Session::resolveLinks(const thrift::LinkRef& ref) const {
  const auto& a = *ref.localNode();
  const auto& b = *ref.remoteNode();

  for (const auto* node : {&a, &b}) {
    if (*node == dutNodeName_ || !topology_.routers.contains(*node)) {
      thrift::UnknownNodeError error;
      error.message() = fmt::format("Unknown synthetic node: {}", *node);
      throw error;
    }
  }

  const auto& local = topology_.getRouter(a);
  const auto& remote = topology_.getRouter(b);
  std::set<LinkKey> resolved;
  for (const auto& adjacency : local.adjacencies) {
    if (adjacency.remoteRouterName != b ||
        (ref.localIfName().has_value() &&
         *ref.localIfName() != adjacency.localIfName) ||
        (ref.remoteIfName().has_value() &&
         *ref.remoteIfName() != adjacency.remoteIfName)) {
      continue;
    }
    const auto reciprocal = std::any_of(
        remote.adjacencies.begin(),
        remote.adjacencies.end(),
        [&](const auto& candidate) {
          return candidate.remoteRouterName == a &&
              candidate.localIfName == adjacency.remoteIfName &&
              candidate.remoteIfName == adjacency.localIfName;
        });
    if (!reciprocal) {
      thrift::UnknownAdjacencyError error;
      error.message() = fmt::format(
          "Missing reverse adjacency for {}:{} to {}:{}",
          a,
          adjacency.localIfName,
          b,
          adjacency.remoteIfName);
      throw error;
    }
    resolved.insert(
        makeLinkKey({a, adjacency.localIfName}, {b, adjacency.remoteIfName}));
  }

  const bool hasInterfaceSelector =
      ref.localIfName().has_value() || ref.remoteIfName().has_value();
  if (resolved.empty() || (hasInterfaceSelector && resolved.size() != 1)) {
    thrift::UnknownAdjacencyError error;
    error.message() = fmt::format("Cannot resolve link from {} to {}", a, b);
    throw error;
  }
  return resolved;
}

std::set<Session::LinkKey>
Session::resolveLinkChanges(
    const std::vector<thrift::LinkRef>& refs, bool up) const {
  std::set<LinkKey> changes;
  for (const auto& ref : refs) {
    const auto links = resolveLinks(ref);
    if (downedNodes_.contains(*ref.localNode()) ||
        downedNodes_.contains(*ref.remoteNode())) {
      thrift::UnknownAdjacencyError error;
      error.message() = "Both link endpoints must be up";
      throw error;
    }

    const auto initialSize = changes.size();
    for (const auto& link : links) {
      if (downedLinks_.contains(link) == up && !changes.insert(link).second) {
        thrift::UnknownAdjacencyError error;
        error.message() = "Duplicate link in request";
        throw error;
      }
    }
    if (changes.size() == initialSize) {
      thrift::UnknownAdjacencyError error;
      error.message() = up ? "Link is already up" : "Link is already down";
      throw error;
    }
  }
  return changes;
}

void
Session::setDownedLinks(const std::set<LinkKey>& links, bool down) {
  for (const auto& link : links) {
    if (down) {
      downedLinks_.insert(link);
    } else {
      downedLinks_.erase(link);
    }
  }
}

void
Session::setLinks(const std::vector<thrift::LinkRef>& refs, bool up) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  const auto links = resolveLinkChanges(refs, up);
  if (links.empty()) {
    return;
  }

  std::set<std::string> endpoints;
  for (const auto& [a, b] : links) {
    endpoints.insert(a.node);
    endpoints.insert(b.node);
  }

  setDownedLinks(links, !up);
  try {
    publishAdjacencyChanges(endpoints, up ? "upLinks" : "downLinks");
  } catch (...) {
    setDownedLinks(links, up);
    restoreAdjacencyChanges(endpoints);
    throw;
  }
  XLOGF(INFO, "[CMD] {} links now {}", links.size(), up ? "UP" : "DOWN");
}

void
Session::downLink(const std::string& a, const std::string& b) {
  downLinks({nodePair(a, b)});
}

void
Session::upLink(const std::string& a, const std::string& b) {
  upLinks({nodePair(a, b)});
}

void
Session::setLinkState(const thrift::LinkRef& link, bool up) {
  requireLinkInterface(link);
  setLinks({link}, up);
}

void
Session::flapLinkRef(const thrift::LinkRef& link, int cycles, int intervalMs) {
  requireLinkInterface(link);
  flapLinks({link}, cycles, intervalMs);
}

void
Session::setLinkMetric(const thrift::LinkRef& ref, int32_t metric) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  const auto links = resolveLinks(ref);
  if (links.size() != 1 || metric <= 0) {
    thrift::UnknownAdjacencyError error;
    error.message() = "Link metric requires one link and a positive value";
    throw error;
  }
  const auto& link = *links.begin();
  const auto& [a, b] = link;
  const auto direction = a.node == *ref.localNode() ? link : LinkKey{b, a};
  std::optional<int32_t> previous;
  const auto [it, inserted] = linkMetrics_.try_emplace(direction, metric);
  if (!inserted) {
    previous = std::exchange(it->second, metric);
  }

  if (downedNodes_.contains(a.node) || downedNodes_.contains(b.node) ||
      downedLinks_.contains(link)) {
    return;
  }

  const std::set<std::string> nodes{direction.first.node};
  try {
    publishAdjacencyChanges(nodes, "setLinkMetric");
  } catch (...) {
    if (previous) {
      it->second = *previous;
    } else {
      linkMetrics_.erase(it);
    }
    restoreAdjacencyChanges(nodes);
    throw;
  }
}

std::set<std::string>
Session::activeNeighbors(const VirtualRouter& router) const {
  std::set<std::string> result;
  for (const auto& adj : router.adjacencies) {
    const auto& neighbor = adj.remoteRouterName;
    if (neighbor != dutNodeName_ && topology_.routers.contains(neighbor) &&
        !downedNodes_.contains(neighbor)) {
      result.insert(neighbor);
    }
  }
  return result;
}

Session::KeyValsByArea
Session::buildAdjacencyKeyVals(const std::set<std::string>& nodes) {
  KeyValsByArea keyValsByArea;
  for (const auto& node : nodes) {
    const auto& router = topology_.getRouter(node);
    auto database =
        KvStoreThriftInjector::buildAdjacencyDatabase(router, topology_);
    std::erase_if(*database.adjacencies(), [&](const auto& adjacency) {
      return downedNodes_.contains(*adjacency.otherNodeName()) ||
          downedLinks_.contains(makeLinkKey(
              {node, *adjacency.ifName()},
              {*adjacency.otherNodeName(), *adjacency.otherIfName()}));
    });
    for (auto& adjacency : *database.adjacencies()) {
      const LinkKey direction{
          {node, *adjacency.ifName()},
          {*adjacency.otherNodeName(), *adjacency.otherIfName()}};
      if (const auto metric = linkMetrics_.find(direction);
          metric != linkMetrics_.end()) {
        adjacency.metric() = metric->second;
      }
    }
    const int64_t version = cmdVersion_.fetch_add(1) + 1;
    auto [key, value] =
        KvStoreThriftInjector::createAdjKeyValue(database, version);
    keyValsByArea[router.area].emplace(std::move(key), std::move(value));
  }
  return keyValsByArea;
}

void
Session::publishAdjacencyChanges(
    const std::set<std::string>& nodes, const char* op) {
  const auto keyValsByArea = buildAdjacencyKeyVals(nodes);
  injectAllOrThrow(keyValsByArea, op);
  propagateKeyVals(keyValsByArea);
}

void
Session::restoreAdjacencyChanges(const std::set<std::string>& nodes) {
  try {
    const auto rollback = buildAdjacencyKeyVals(nodes);
    injectKeyVals(rollback);
    propagateKeyVals(rollback);
  } catch (...) {
    XLOG(ERR, "Failed to restore synthetic adjacencies");
  }
}

void
Session::propagateKeyVals(const KeyValsByArea& keyValsByArea) {
  if (!kvManager_) {
    return;
  }
  for (const auto& [area, keyVals] : keyValsByArea) {
    kvManager_->propagateKeyUpdates(keyVals, area);
  }
}

void
Session::injectKeyVals(const KeyValsByArea& keyValsByArea) {
  if (!injector_ || !injector_->isConnected()) {
    return;
  }
  for (const auto& [area, keyVals] : keyValsByArea) {
    injector_->injectKeyVals(keyVals, area);
  }
}

void
Session::injectAllOrThrow(const KeyValsByArea& keyValsByArea, const char* op) {
  if (!injector_ || !injector_->isConnected()) {
    return;
  }
  for (const auto& [area, keyVals] : keyValsByArea) {
    const size_t injected = injector_->injectKeyVals(keyVals, area);
    if (injected != keyVals.size()) {
      throw std::runtime_error(
          fmt::format(
              "{} injection incomplete in area '{}': {} of {} keys written to DUT",
              op,
              area,
              injected,
              keyVals.size()));
    }
  }
}

void
Session::downNodes(const std::vector<std::string>& names) {
  std::lock_guard<std::mutex> g(mutationMutex_);

  /*
   * Validate the whole batch up front; reject atomically (nothing applied).
   * std::set both dedups repeated names and gives a stable iteration order.
   */
  std::set<std::string> batch;
  for (const auto& name : names) {
    if (name == dutNodeName_) {
      thrift::UnknownNodeError e;
      e.message() = fmt::format("cannot manipulate the DUT directly: {}", name);
      throw e;
    }
    if (topology_.routers.count(name) == 0) {
      thrift::UnknownNodeError e;
      e.message() = fmt::format("Unknown node: {}", name);
      throw e;
    }
    if (downedNodes_.count(name)) {
      thrift::UnknownNodeError e;
      e.message() = fmt::format("Node {} is already down", name);
      throw e;
    }
    batch.insert(name);
  }
  if (batch.empty()) {
    return;
  }

  /*
   * Apply the new downed state before rebuilding the remaining adjacencies.
   */
  for (const auto& name : batch) {
    downedNodes_.insert(name);
  }
  // Fail the Spark side for any batch members that are direct DUT neighbors.
  if (sparkFaker_) {
    for (const auto& name : batch) {
      sparkFaker_->failNeighbor(name);
    }
  }
  // Remove each downed node's own adj DB from both sinks.
  for (const auto& name : batch) {
    const int64_t v = cmdVersion_.fetch_add(1) + 1;
    const auto& area = topology_.getRouter(name).area;
    if (kvManager_) {
      kvManager_->simulateNodeRemoval(name, v, area);
    }
    if (injector_ && injector_->isConnected()) {
      injector_->removeNode(name, v, area);
    }
  }
  /*
   * Rebuild every still-up neighbor of any downed node exactly once, then
   * inject as a single wave so the DUT processes one convergence event.
   */
  std::set<std::string> affected;
  for (const auto& name : batch) {
    for (const auto& adj : topology_.getRouter(name).adjacencies) {
      const auto& nbr = adj.remoteRouterName;
      if (topology_.routers.count(nbr) == 0 || nbr == dutNodeName_ ||
          downedNodes_.count(nbr)) {
        continue;
      }
      affected.insert(nbr);
    }
  }
  const auto keyValsByArea = buildAdjacencyKeyVals(affected);
  propagateKeyVals(keyValsByArea);
  injectAllOrThrow(keyValsByArea, "downNodes");
  XLOGF(
      INFO,
      "[CMD] {} nodes now DOWN ({} neighbor adj DBs updated)",
      batch.size(),
      affected.size());
}

void
Session::upNodes(const std::vector<std::string>& names) {
  std::lock_guard<std::mutex> g(mutationMutex_);

  std::set<std::string> batch;
  for (const auto& name : names) {
    if (name == dutNodeName_) {
      thrift::UnknownNodeError e;
      e.message() = fmt::format("cannot manipulate the DUT directly: {}", name);
      throw e;
    }
    if (topology_.routers.count(name) == 0) {
      thrift::UnknownNodeError e;
      e.message() = fmt::format("Unknown node: {}", name);
      throw e;
    }
    if (!downedNodes_.count(name)) {
      thrift::UnknownNodeError e;
      e.message() = fmt::format("Node {} is not down", name);
      throw e;
    }
    batch.insert(name);
  }
  if (batch.empty()) {
    return;
  }

  /*
   * Restore the nodes before rebuilding. Links in downedLinks_ stay down.
   */
  for (const auto& name : batch) {
    downedNodes_.erase(name);
  }
  if (sparkFaker_) {
    for (const auto& name : batch) {
      sparkFaker_->recoverNeighbor(name);
    }
  }
  /*
   * Rebuild the restored nodes' own adj DBs AND every still-up neighbor, once
   * each, against the post-restore state.
   */
  std::set<std::string> toBuild(batch.begin(), batch.end());
  for (const auto& name : batch) {
    for (const auto& adj : topology_.getRouter(name).adjacencies) {
      const auto& nbr = adj.remoteRouterName;
      if (topology_.routers.count(nbr) == 0 || nbr == dutNodeName_ ||
          downedNodes_.count(nbr)) {
        continue;
      }
      toBuild.insert(nbr);
    }
  }
  const auto keyValsByArea = buildAdjacencyKeyVals(toBuild);
  propagateKeyVals(keyValsByArea);
  injectAllOrThrow(keyValsByArea, "upNodes");
  XLOGF(
      INFO,
      "[CMD] {} nodes now UP ({} adj DBs updated)",
      batch.size(),
      toBuild.size());
}

void
Session::downLinks(const std::vector<thrift::LinkRef>& links) {
  setLinks(links, /*up=*/false);
}

void
Session::upLinks(const std::vector<thrift::LinkRef>& links) {
  setLinks(links, /*up=*/true);
}

void
Session::setFlapDoneCallbackForTest(std::function<void()> cb) {
  std::lock_guard<std::mutex> g(flapMutex_);
  flapDoneCb_ = std::move(cb);
}

void
Session::flapLink(
    const std::string& a, const std::string& b, int cycles, int intervalMs) {
  flapLinks({nodePair(a, b)}, cycles, intervalMs);
}

void
Session::flapLinks(
    const std::vector<thrift::LinkRef>& links, int cycles, int intervalMs) {
  if (cycles <= 0 || links.empty()) {
    return; // nothing to do
  }

  // Resolve the exact links before scheduling. A node-pair flap must restore
  // only the links it took down.
  std::vector<thrift::LinkRef> selected;
  {
    std::lock_guard<std::mutex> lock(mutationMutex_);
    for (const auto& link : resolveLinkChanges(links, /*up=*/false)) {
      selected.push_back(linkRef(link, /*includeInterfaces=*/true));
    }
  }

  const auto wait = std::chrono::milliseconds(std::max(0, intervalMs));

  std::lock_guard<std::mutex> g(flapMutex_);
  if (flapStop_) {
    return; // session is shutting down; don't start new work
  }
  /*
   * Lazily create the flap thread pool (sessions that never flap pay nothing).
   * The pool recycles threads, so completed flaps don't accumulate over a long
   * session; ~Session() join()s it after signalling flapStop_.
   */
  if (!flapExecutor_) {
    flapExecutor_ =
        std::make_unique<folly::CPUThreadPoolExecutor>(kFlapThreads);
  }
  /*
   * Copy `links` into the worker. Each cycle drives the symmetric bulk
   * downLinks/upLinks (a flap is bidirectional). Exceptions (e.g. a racing
   * operator op) abort THIS flap only — they must not escape the task.
   */
  const auto linkCount = selected.size();
  flapExecutor_->add([this, links = std::move(selected), cycles, wait]() {
    try {
      for (int i = 0; i < cycles; ++i) {
        {
          std::unique_lock<std::mutex> lk(flapMutex_);
          if (flapStop_) {
            break;
          }
        }
        downLinks(links);
        {
          std::unique_lock<std::mutex> lk(flapMutex_);
          flapCv_.wait_for(lk, wait, [this]() { return flapStop_; });
          if (flapStop_) {
            break;
          }
        }
        upLinks(links);
        {
          std::unique_lock<std::mutex> lk(flapMutex_);
          flapCv_.wait_for(lk, wait, [this]() { return flapStop_; });
          if (flapStop_) {
            break;
          }
        }
      }
    } catch (const std::exception& ex) {
      XLOGF(ERR, "[flap] aborted ({} links): {}", links.size(), ex.what());
    }
    /*
     * Test hook: signal completion so tests can wait deterministically (no
     * sleep-poll). Copy under the lock, invoke outside it. No-op in production.
     */
    std::function<void()> cb;
    {
      std::lock_guard<std::mutex> lk(flapMutex_);
      cb = flapDoneCb_;
    }
    if (cb) {
      cb();
    }
  });
  XLOGF(
      INFO,
      "[CMD] flap started: {} links x{} cycles @ {}ms",
      linkCount,
      cycles,
      wait.count());
}

thrift::TestStatus
Session::getStatus() const {
  std::lock_guard<std::mutex> g(mutationMutex_);
  thrift::TestStatus s;
  s.running() = true;
  s.activeConfig() = config_;
  for (const auto& n : downedNodes_) {
    s.downedNodes()->push_back(n);
  }
  std::map<std::pair<std::string, std::string>, std::vector<const LinkKey*>>
      linksByNodes;
  for (const auto& link : downedLinks_) {
    const auto& [a, b] = link;
    if (!downedNodes_.contains(a.node) && !downedNodes_.contains(b.node)) {
      linksByNodes[{a.node, b.node}].push_back(&link);
    }
  }
  for (const auto& [nodes, links] : linksByNodes) {
    const auto& [a, b] = nodes;
    const auto& adjacencies = topology_.getRouter(a).adjacencies;
    const bool hasUpLink = std::any_of(
        adjacencies.begin(), adjacencies.end(), [&](const auto& adjacency) {
          return adjacency.remoteRouterName == b &&
              !downedLinks_.contains(makeLinkKey(
                  {a, adjacency.localIfName}, {b, adjacency.remoteIfName}));
        });
    if (hasUpLink) {
      for (const auto* link : links) {
        s.downedLinks()->push_back(linkRef(*link, /*includeInterfaces=*/true));
      }
    } else {
      s.downedLinks()->push_back(nodePair(a, b));
    }
  }
  s.dutConnected() = injector_ && injector_->isConnected();
  s.elapsedSec() = std::chrono::duration_cast<std::chrono::seconds>(
                       std::chrono::steady_clock::now() - startedAt_)
                       .count();
  /*
   * neighborCount is optional and, per the IDL, must stay unset when
   * simulateNeighbors=false (sparkFaker_ is null) so a client can distinguish
   * "0 neighbors" from "neighbor simulation disabled".
   */
  if (sparkFaker_) {
    s.neighborCount() = static_cast<int32_t>(sparkFaker_->getNeighborCount());
  }
  return s;
}
thrift::NeighborStats
Session::getNeighborStats() const {
  std::lock_guard<std::mutex> g(mutationMutex_);
  thrift::NeighborStats out;
  if (!sparkFaker_) {
    /*
     * simulateNeighbors=false: all-zero counters, empty neighbor list (the IDL
     * default-initializes the numeric fields to 0).
     */
    return out;
  }
  /*
   * Same data the legacy ScaleTestServer.cpp periodic/final stats dump printed,
   * but structured: aggregate packet counters plus the per-neighbor table.
   */
  const auto& s = sparkFaker_->getStats();
  out.hellosSent() = static_cast<int64_t>(s.hellosSent.load());
  out.hellosReceived() = static_cast<int64_t>(s.hellosReceived.load());
  out.handshakesSent() = static_cast<int64_t>(s.handshakesSent.load());
  out.handshakesReceived() = static_cast<int64_t>(s.handshakesReceived.load());
  out.heartbeatsSent() = static_cast<int64_t>(s.heartbeatsSent.load());
  out.heartbeatsReceived() = static_cast<int64_t>(s.heartbeatsReceived.load());
  out.parseErrors() = static_cast<int64_t>(s.parseErrors.load());
  out.neighborsEstablished() =
      static_cast<int32_t>(s.neighborsEstablished.load());
  out.totalNeighbors() = static_cast<int32_t>(sparkFaker_->getNeighborCount());
  for (auto& v : sparkFaker_->getNeighborViews()) {
    thrift::SparkNeighborState n;
    n.name() = std::move(v.name);
    n.state() = std::move(v.state);
    n.dutNode() = std::move(v.dutNodeName);
    n.failed() = v.failed;
    out.neighbors()->push_back(std::move(n));
  }
  return out;
}
void
Session::configureSparkPeer(
    const std::string& node, const thrift::SparkPeerControls& controls) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  if (!sparkFaker_) {
    thrift::SparkPeerError error;
    error.message() = "This session has no simulated Spark peers";
    throw error;
  }
  sparkFaker_->configurePeer(node, controls);
}

void
Session::restartSparkPeer(const std::string& node, int32_t downtimeMs) {
  std::lock_guard<std::mutex> lock(mutationMutex_);
  if (!sparkFaker_) {
    thrift::SparkPeerError error;
    error.message() = "This session has no simulated Spark peers";
    throw error;
  }
  sparkFaker_->restartPeer(node, downtimeMs);
}

thrift::RouteCounts
Session::verifyRoutes() const {
  /*
   * Hold mutationMutex_ across the RPC: injector_ is shared with the mutation
   * paths (downNode/upNode/down|upLink all call injector_->injectKeyVals), so
   * serializing here avoids concurrent use of the same Thrift client. The query
   * is a single RPC; blocking mutations briefly is acceptable for the
   * single-operator harness.
   */
  std::lock_guard<std::mutex> g(mutationMutex_);
  thrift::RouteCounts rc;
  rc.unicastRoutes() = 0;
  rc.mplsRoutes() = 0;
  if (!injector_ || !injector_->isConnected()) {
    return rc;
  }
  auto routeDb = injector_->getRouteDatabase(dutNodeName_);
  rc.unicastRoutes() = static_cast<int64_t>(routeDb.unicastRoutes()->size());
  rc.mplsRoutes() = static_cast<int64_t>(routeDb.mplsRoutes()->size());
  return rc;
}
void
Session::maybeStartFakeKeyBump() {
  const int32_t numFakeKeys =
      config_.injection()->numFakeKeysPerNode().value_or(0);
  const int32_t intervalSec =
      config_.injection()->fakeKeyVersionBumpIntervalSec().value_or(0);
  if (numFakeKeys <= 0 || intervalSec <= 0) {
    return; // feature disabled
  }
  /*
   * FunctionScheduler fires onTimerTick() on its own thread every intervalSec
   * (no 1s polling like the legacy main loop — the scheduler gives us the exact
   * cadence). scheduler_ is declared last among the runtime members, so it is
   * destroyed FIRST in ~Session(); its dtor joins the worker (waiting for any
   * in-flight bump to finish) before injector_/kvManager_ are torn down, so the
   * callback never touches freed state.
   */
  scheduler_->addFunction(
      [this]() { onTimerTick(); },
      std::chrono::seconds(intervalSec),
      "fakeKeyBump");
  scheduler_->start();
  XLOGF(
      INFO,
      "[bump] periodic fake-key bump enabled: {} keys/node every {}s",
      numFakeKeys,
      intervalSec);
}
void
Session::onTimerTick() {
  // One scheduler tick == one bump (the interval is enforced by the scheduler).
  bumpFakeKeys();
}
void
Session::bumpFakeKeys() {
  const int32_t numFakeKeys =
      config_.injection()->numFakeKeysPerNode().value_or(0);
  if (numFakeKeys <= 0) {
    return;
  }
  const int64_t version = ++fakeKeyVersion_;

  /*
   * Regenerate the fake keys for every router at the new version. Fake keys
   * (fakekeys{i}:{node}) are independent of the adj: keys that down/up mutate,
   * so we intentionally bump ALL routers regardless of downed state — matching
   * the legacy behavior.
   */
  auto keyValsByArea = KvStoreThriftInjector::buildFakeKeyValsByArea(
      topology_, numFakeKeys, version);
  if (const auto areas = config_.topology()->areas(); areas.has_value()) {
    KvStoreThriftInjector::retainConfiguredAreas(keyValsByArea, *areas);
  }

  /*
   * Push to BOTH sinks so their versions stay aligned. Hold mutationMutex_
   * across the injector_ RPC: the mutation paths (downNode/upNode/down|upLink)
   * also drive injector_->injectKeyVals, and the injector's Thrift client must
   * not be used concurrently from two threads.
   */
  std::lock_guard<std::mutex> g(mutationMutex_);
  injectKeyVals(keyValsByArea);
  propagateKeyVals(keyValsByArea);
  XLOGF(INFO, "[bump] fake key versions -> {}", version);
}

} // namespace openr
