/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

/*
 * ScaleTestServer - Real network scale testing against a DUT
 *
 * This binary connects to a real OpenR switch (FBOSS/EOS) via VLAN trunk
 * and runs scale tests using SparkFaker (for neighbor simulation) and
 * KvStoreThriftInjector (for topology injection).
 *
 * Usage:
 *   buck2 run fbcode//openr/tests/scale:scale_test_server -- \
 *     --dut_host=192.168.1.1 \
 *     --interfaces=eth0.1,eth0.2,eth0.3,eth0.4 \
 *     --num_spines=64 \
 *     --num_leaves=252
 */

#include <arpa/inet.h>
#include <fcntl.h>
#include <ifaddrs.h>
#include <net/if.h>
#include <netinet/in.h>
#include <unistd.h>
#include <atomic>
#include <cerrno>
#include <chrono>
#include <csignal>
#include <map>
#include <memory>
#include <mutex>
#include <queue>
#include <set>
#include <thread>

#include <fmt/format.h>
#include <folly/String.h>
#include <folly/init/Init.h>
#include <folly/logging/xlog.h>
#include <gflags/gflags.h>

#include <openr/tests/scale/DutMonitor.h>
#include <openr/tests/scale/FakeKvStoreManager.h>
#include <openr/tests/scale/InterruptibleCommandReader.h>
#include <openr/tests/scale/KvStoreDataBuilder.h>
#include <openr/tests/scale/KvStoreThriftInjector.h>
#include <openr/tests/scale/NetInterfaceUtils.h>
#include <openr/tests/scale/RealSparkIo.h>
#include <openr/tests/scale/SparkFaker.h>
#include <openr/tests/scale/TopologyFactory.h>
#include <openr/tests/scale/TopologyGenerator.h>

#include <neteng/test_infra/routing_qualification/telemetry/ScaleTestUsageLogger.h>

DEFINE_string(dut_host, "192.168.1.1", "DUT hostname or IP address");

DEFINE_int32(dut_port, 2018, "DUT OpenR thrift port");

DEFINE_string(
    interfaces,
    "",
    "Comma-separated list of VLAN interfaces (e.g., eth0.1,eth0.2,eth0.3,eth0.4)");

DEFINE_int32(num_spines, 64, "Number of spine neighbors to simulate");

DEFINE_int32(num_leaves, 252, "Number of leaf nodes in the topology");

DEFINE_int32(
    num_super_spines,
    0,
    "Number of super-spine nodes (0 for 2-tier, >0 for 3-tier)");

DEFINE_int32(num_pods, 8, "Number of pods in the topology");

DEFINE_int32(
    num_sites,
    20,
    "Number of eb-site nodes (0 = none). Each site connects to num_leaves/num_sites leaves");

DEFINE_int32(
    num_prefixes_per_node,
    11,
    "Number of IPv6 prefixes each router advertises. When "
    "--generate_ipv4_prefixes is set, the same number of IPv4 prefixes is "
    "advertised in addition");

DEFINE_bool(
    generate_ipv4_prefixes,
    false,
    "Generate the same number of IPv4 /32 prefixes as IPv6 /128 prefixes per "
    "router");

DEFINE_int64(
    prefix_seed,
    0,
    "Derive each node's prefixes from (prefix_seed, node name, prefix index) "
    "instead of drawing them at random. 0 = random (default). A non-zero seed "
    "makes the injected prefix key names predictable off-box from the topology "
    "flags alone, and makes re-injection overwrite the previous run's keys "
    "instead of adding a fresh disjoint set");

DEFINE_string(
    topology_type,
    "bbf-simple",
    "Topology type, e.g. fabric, ring, or grid (build-specific types may also be available)");

DEFINE_bool(
    inject_topology, true, "Inject the full topology into DUT's KvStore");

DEFINE_bool(
    simulate_neighbors, true, "Simulate Spark neighbors via real UDP packets");

DEFINE_int32(
    run_duration_sec,
    0,
    "Duration to run in seconds (0 = run until interrupted)");

DEFINE_bool(verify_routes, true, "Verify routes are computed after injection");

DEFINE_int32(
    fake_kvstore_base_port,
    3000,
    "Base port for per-neighbor FakeKvStore Thrift servers");

DEFINE_bool(
    enable_fake_kvstore,
    true,
    "Enable per-neighbor FakeKvStore servers for KvStore sync");

DEFINE_string(
    fake_kvstore_tls_cert,
    "",
    "Server certificate (PEM) for the FakeKvStore servers, for example "
    "/var/facebook/x509_svc/openr_server.pem. Empty = plaintext servers. A DUT "
    "whose KvStore peers use only TLS needs it");

DEFINE_string(
    fake_kvstore_tls_key,
    "",
    "Private key (PEM) for --fake_kvstore_tls_cert. Empty = the key is in the "
    "certificate file");

DEFINE_string(
    fake_kvstore_tls_ca,
    "",
    "CA bundle (PEM) that verifies the DUT's client certificate, for example "
    "/var/facebook/rootcanal/ca.pem. Required with --fake_kvstore_tls_cert");

DEFINE_int32(
    num_fake_keys_per_node,
    0,
    "Number of fake keys per node (0 = disabled). "
    "Simulates extra key injection like fakekeys0:<nodeName>, fakekeys1:<nodeName>, ...");

DEFINE_int32(
    fake_key_version_bump_interval_sec,
    60,
    "Interval in seconds to bump fake key versions (0 = disabled). "
    "Simulates LSP agent periodically updating keys.");

DEFINE_string(
    dut_role,
    "spine",
    "Role of the DUT: 'leaf' (neighbors are spines) or 'spine' (neighbors are leaves + control nodes)");

DEFINE_string(
    areas,
    "",
    "Comma-separated area names. With >= 2 names the base topology is replicated "
    "into each area and the DUT is patched in as an ABR spanning all of them. "
    "Empty or a single name keeps single-area behavior (default area \"0\").");

namespace {

constexpr std::string_view kUsageScubaDataset{
    "dc_routing_openr_scale_test_usage"};

std::pair<size_t, size_t>
countPrefixFamilies(const openr::Topology& topology) {
  size_t ipv4Count = 0;
  size_t ipv6Count = 0;
  for (const auto& routerEntry : topology.routers) {
    const auto& router = routerEntry.second;
    for (const auto& entry : router.advertisedPrefixes) {
      if (openr::toIPAddress(*entry.prefix()->prefixAddress()).isV4()) {
        ++ipv4Count;
      } else {
        ++ipv6Count;
      }
    }
  }
  return {ipv4Count, ipv6Count};
}

/*
 * Node ID for the DUT router entry in the topology. Chosen to be well
 * above any simulated router ID so it never collides.
 */
constexpr int kDutNodeId{99999};

std::atomic<bool> g_running{true};
std::atomic<int> g_commandStopFd{-1};
std::atomic<int> g_receivedSignal{0};

static_assert(std::atomic<bool>::is_always_lock_free);
static_assert(std::atomic<int>::is_always_lock_free);

void
requestShutdown() noexcept {
  const int savedErrno = errno;
  g_running.store(false, std::memory_order_relaxed);
  const int stopFd = g_commandStopFd.load(std::memory_order_relaxed);
  if (stopFd >= 0) {
    constexpr char kStop = 1;
    (void)::write(stopFd, &kStop, sizeof(kStop));
  }
  errno = savedErrno;
}

void
signalHandler(int signal) {
  g_receivedSignal.store(signal, std::memory_order_relaxed);
  requestShutdown();
}

/*
 * Parse comma-separated interface list into vector
 */
std::vector<std::string>
parseInterfaces(const std::string& interfaces) {
  std::vector<std::string> result;
  std::stringstream ss(interfaces);
  std::string item;
  while (std::getline(ss, item, ',')) {
    if (!item.empty()) {
      result.push_back(item);
    }
  }
  return result;
}

/*
 * Get interface index from name using if_nametoindex
 */
int
getIfIndex(const std::string& ifName) {
  unsigned int idx = if_nametoindex(ifName.c_str());
  if (idx == 0) {
    XLOGF(ERR, "Failed to get ifIndex for {}: {}", ifName, strerror(errno));
    return -1;
  }
  return static_cast<int>(idx);
}

/*
 * Check if an IPv6 link-local address is auto-generated via EUI-64.
 * EUI-64 addresses have 0xff 0xfe at bytes 11-12 of the address,
 * derived from the interface MAC address. Configured addresses
 * (manually assigned) won't have this pattern.
 */
bool
isEui64LinkLocal(const struct in6_addr& addr) {
  return addr.s6_addr[11] == 0xff && addr.s6_addr[12] == 0xfe;
}

/*
 * Get all link-local IPv6 addresses of an interface using getifaddrs().
 * Returns all fe80:: addresses found, ordered so that configured (non-EUI-64)
 * addresses come before auto-generated (EUI-64) ones. This way the caller
 * can prefer the configured address by picking the first element.
 */
std::vector<std::string>
getIfLinkLocalAddrs(const std::string& ifName) {
  struct ifaddrs* ifaddr = nullptr;
  if (getifaddrs(&ifaddr) == -1) {
    XLOGF(ERR, "getifaddrs failed: {}", strerror(errno));
    return {};
  }

  std::vector<std::string> configured;
  std::vector<std::string> autoGenerated;
  for (auto* ifa = ifaddr; ifa != nullptr; ifa = ifa->ifa_next) {
    if (ifa->ifa_addr == nullptr || ifa->ifa_addr->sa_family != AF_INET6) {
      continue;
    }
    if (ifName != ifa->ifa_name) {
      continue;
    }
    auto* sin6 = reinterpret_cast<struct sockaddr_in6*>(ifa->ifa_addr);
    if (!IN6_IS_ADDR_LINKLOCAL(&sin6->sin6_addr)) {
      continue;
    }
    char buf[INET6_ADDRSTRLEN];
    if (inet_ntop(AF_INET6, &sin6->sin6_addr, buf, sizeof(buf))) {
      if (isEui64LinkLocal(sin6->sin6_addr)) {
        autoGenerated.emplace_back(buf);
      } else {
        configured.emplace_back(buf);
      }
    }
  }

  freeifaddrs(ifaddr);

  /*
   * Return configured addresses first so the caller prefers them.
   */
  std::vector<std::string> result;
  result.reserve(configured.size() + autoGenerated.size());
  result.insert(result.end(), configured.begin(), configured.end());
  result.insert(result.end(), autoGenerated.begin(), autoGenerated.end());

  if (result.empty()) {
    XLOGF(WARN, "No link-local IPv6 address found on {}", ifName);
  }
  return result;
}

void
publishKeyVals(
    const openr::KvStoreThriftInjector::KeyValsByArea& keyValsByArea,
    openr::KvStoreThriftInjector* injector,
    openr::FakeKvStoreManager* kvManager) {
  for (const auto& [area, keyVals] : keyValsByArea) {
    if (injector && injector->isConnected()) {
      injector->injectKeyVals(keyVals, area);
    }
    if (kvManager) {
      kvManager->propagateKeyUpdates(keyVals, area);
    }
  }
}

/*
 * Process an interactive command (down/up).
 *
 * For direct neighbors (in SparkFaker): controls both Spark and KvStore.
 * For non-neighbors (other topology nodes): controls KvStore only.
 *
 * Updates both the fake neighbor handlers AND the DUT's KvStore directly
 * so that the change takes effect immediately.
 */
void
processCommand(
    const std::string& line,
    openr::SparkFaker* faker,
    openr::FakeKvStoreManager* kvManager,
    openr::KvStoreThriftInjector* injector,
    const openr::Topology& topology,
    const std::string& dutNodeName,
    std::set<std::string>& downedNodes,
    int64_t& cmdVersion) {
  std::istringstream iss(line);
  std::string cmd, nodeName;
  iss >> cmd >> nodeName;

  if (cmd.empty()) {
    return;
  }

  if (nodeName == dutNodeName) {
    XLOG(ERR, "Cannot manipulate the DUT directly");
    return;
  }

  if (cmd == "down") {
    if (nodeName.empty()) {
      XLOG(ERR, "Usage: down <node-name>");
      return;
    }

    if (topology.routers.count(nodeName) == 0) {
      XLOGF(ERR, "Unknown node: {}", nodeName);
      return;
    }

    if (downedNodes.count(nodeName)) {
      XLOGF(WARN, "{} is already down", nodeName);
      return;
    }

    if (faker && faker->failNeighbor(nodeName)) {
      XLOGF(INFO, "[CMD] Spark: failed neighbor {}", nodeName);
    }

    ++cmdVersion;

    /*
     * Remove the downed node's own adj DB.
     */
    const auto& downedRouter = topology.getRouter(nodeName);
    if (kvManager) {
      kvManager->simulateNodeRemoval(nodeName, cmdVersion, downedRouter.area);
    }
    if (injector && injector->isConnected()) {
      injector->removeNode(nodeName, cmdVersion, downedRouter.area);
    }
    XLOGF(INFO, "[CMD] KvStore: removed adj:{}", nodeName);

    /*
     * Update adj DBs of all neighbors of the downed node to drop
     * their adjacency to it. In reality, those neighbors would
     * detect the link failure and update their own adj DBs.
     */
    openr::KvStoreThriftInjector::KeyValsByArea keyValsByArea;
    for (const auto& adj : downedRouter.adjacencies) {
      if (adj.remoteRouterName == dutNodeName ||
          topology.routers.count(adj.remoteRouterName) == 0) {
        continue;
      }
      const auto& neighbor = topology.getRouter(adj.remoteRouterName);
      ++cmdVersion;
      auto [key, value] =
          openr::KvStoreDataBuilder::buildAdjKeyValueWithLinkDown(
              neighbor, topology, nodeName, cmdVersion);
      keyValsByArea[neighbor.area].emplace(std::move(key), std::move(value));
    }
    publishKeyVals(keyValsByArea, injector, kvManager);

    downedNodes.insert(nodeName);
    XLOGF(INFO, "[CMD] {} is now DOWN", nodeName);

  } else if (cmd == "up") {
    if (nodeName.empty()) {
      XLOG(ERR, "Usage: up <node-name>");
      return;
    }

    if (!downedNodes.count(nodeName)) {
      XLOGF(WARN, "{} is not down", nodeName);
      return;
    }

    if (faker && faker->recoverNeighbor(nodeName)) {
      XLOGF(INFO, "[CMD] Spark: recovered neighbor {}", nodeName);
    }

    ++cmdVersion;

    /*
     * Restore the downed node's full adj DB.
     */
    const auto& recoveredRouter = topology.getRouter(nodeName);
    openr::KvStoreThriftInjector::KeyValsByArea keyValsByArea;
    {
      auto [key, value] = openr::KvStoreDataBuilder::buildAdjKeyValue(
          recoveredRouter, topology, cmdVersion);
      keyValsByArea[recoveredRouter.area].emplace(
          std::move(key), std::move(value));
    }
    XLOGF(INFO, "[CMD] KvStore: restored adj:{}", nodeName);

    /*
     * Restore adj DBs of all neighbors to include the recovered node.
     */
    for (const auto& adj : recoveredRouter.adjacencies) {
      if (adj.remoteRouterName == dutNodeName ||
          topology.routers.count(adj.remoteRouterName) == 0) {
        continue;
      }
      const auto& neighbor = topology.getRouter(adj.remoteRouterName);
      ++cmdVersion;
      auto [key, value] = openr::KvStoreDataBuilder::buildAdjKeyValue(
          neighbor, topology, cmdVersion);
      keyValsByArea[neighbor.area].emplace(std::move(key), std::move(value));
    }
    publishKeyVals(keyValsByArea, injector, kvManager);

    downedNodes.erase(nodeName);
    XLOGF(INFO, "[CMD] {} is now UP", nodeName);

  } else {
    XLOGF(ERR, "Unknown command: {}. Use 'down <node>' or 'up <node>'", cmd);
  }
}

} // namespace

int
main(int argc, char** argv) {
  folly::Init init(&argc, &argv);
  facebook::neteng::routing_qualification::ScaleTestUsageLogger usageLogger{
      kUsageScubaDataset};

  std::signal(SIGINT, signalHandler);
  std::signal(SIGTERM, signalHandler);

  XLOG(
      INFO,
      "\n"
      "╔══════════════════════════════════════════════════════════╗\n"
      "║          OpenR Scale Test Server                         ║\n"
      "╚══════════════════════════════════════════════════════════╝");

  XLOG(INFO, "[SCALE-TEST] Configuration:");
  XLOGF(INFO, "  DUT Host:        {}:{}", FLAGS_dut_host, FLAGS_dut_port);
  XLOGF(INFO, "  DUT Role:        {}", FLAGS_dut_role);
  XLOGF(INFO, "  Topology:        {}", FLAGS_topology_type);
  XLOGF(INFO, "  Spines:          {}", FLAGS_num_spines);
  XLOGF(INFO, "  Leaves:          {}", FLAGS_num_leaves);
  XLOGF(INFO, "  Super-spines:    {}", FLAGS_num_super_spines);
  XLOGF(INFO, "  Pods:            {}", FLAGS_num_pods);
  XLOGF(INFO, "  EB-Sites:        {}", FLAGS_num_sites);
  XLOGF(
      INFO,
      "  Areas:           {}",
      FLAGS_areas.empty() ? "(single, area 0)" : FLAGS_areas);
  XLOGF(
      INFO,
      "  Prefixes/node:   {} IPv6, {} IPv4",
      FLAGS_num_prefixes_per_node,
      FLAGS_generate_ipv4_prefixes ? FLAGS_num_prefixes_per_node : 0);
  XLOGF(
      INFO,
      "  Interfaces:      {}",
      FLAGS_interfaces.empty() ? "(none)" : FLAGS_interfaces);
  XLOGF(INFO, "  Inject topology: {}", FLAGS_inject_topology ? "yes" : "no");
  XLOGF(INFO, "  Simulate nbrs:   {}", FLAGS_simulate_neighbors ? "yes" : "no");
  XLOGF(INFO, "  Verify routes:   {}", FLAGS_verify_routes ? "yes" : "no");
  XLOGF(
      INFO,
      "  FakeKvStore:     {}",
      FLAGS_enable_fake_kvstore
          ? fmt::format("yes (base port {})", FLAGS_fake_kvstore_base_port)
          : "no");
  XLOGF(INFO, "  Fake keys/node:  {}", FLAGS_num_fake_keys_per_node);
  XLOGF(
      INFO,
      "  Fake key bump:   {} sec (0=disabled)",
      FLAGS_fake_key_version_bump_interval_sec);
  XLOGF(INFO, "  Run duration:    {} sec (0=infinite)", FLAGS_run_duration_sec);
  XLOG(INFO, "");
  XLOG(
      INFO,
      "TIP: Use -v=1 for detailed state transitions, -v=2 for packet-level debug");
  XLOG(INFO, "");

  /*
   * Parse interfaces
   */
  auto interfaces = parseInterfaces(FLAGS_interfaces);
  if (interfaces.empty() && FLAGS_simulate_neighbors) {
    XLOG(ERR, "No interfaces specified. Use --interfaces=eth0.1,eth0.2,...");
    return 1;
  }

  XLOGF(INFO, "Interfaces: {}", FLAGS_interfaces);

  /*
   * Parse area names. parseInterfaces is a generic comma-splitter, reused here.
   * >= 2 areas turns on multi-area: the base topology is replicated per area
   * and the DUT is patched in as an ABR. Mirrors the Session (daemon) path.
   *
   * Trim each token so "--areas=pod, plane" yields {"pod","plane"}: the area
   * strings must match the names replicateAcrossAreas assigns
   * ("<area>-<node>"), so a stray leading space would silently miss the
   * per-area KV bucket below.
   */
  std::vector<std::string> areas;
  for (const auto& token : parseInterfaces(FLAGS_areas)) {
    auto area = folly::trimWhitespace(token).str();
    if (!area.empty()) {
      areas.push_back(area);
    }
  }
  const bool multiArea = areas.size() >= 2;

  /*
   * Build neighbor list based on DUT role.
   * When the DUT is a leaf, its neighbors are spines.
   * When the DUT is a spine, its neighbors are leaves + control nodes.
   */
  const bool dutIsSpine = (FLAGS_dut_role == "spine");
  std::vector<std::string> dutNeighborNames;

  if (dutIsSpine) {
    for (int i = 0; i < FLAGS_num_leaves; ++i) {
      dutNeighborNames.push_back(fmt::format("leaf-{}", i));
    }
    for (int i = 0; i < FLAGS_num_super_spines; ++i) {
      dutNeighborNames.push_back(fmt::format("control-{}", i));
    }
  } else {
    for (int i = 0; i < FLAGS_num_spines; ++i) {
      dutNeighborNames.push_back(fmt::format("spine-{}", i));
    }
    /*
     * DUT is treated as leaf-0. Only connect to the eb-site that
     * owns leaf-0: site = 0 / leavesPerSite = site 0.
     */
    if (FLAGS_num_sites > 0) {
      int leavesPerSite = FLAGS_num_leaves / FLAGS_num_sites;
      int dutSite = (leavesPerSite > 0) ? (0 / leavesPerSite) : 0;
      dutNeighborNames.push_back(fmt::format("eb-site-{}", dutSite));
    }
  }

  /*
   * Multi-area: the DUT is an ABR peering with each area's border nodes.
   * replicateAcrossAreas namespaces every node "<area>-<original>", so the
   * DUT's neighbor set is the base role-based names namespaced per area.
   * Mirrors DutPatcher::buildDutNeighborNames (the Session path).
   */
  if (multiArea) {
    std::vector<std::string> namespaced;
    namespaced.reserve(dutNeighborNames.size() * areas.size());
    for (const auto& area : areas) {
      for (const auto& base : dutNeighborNames) {
        namespaced.push_back(fmt::format("{}-{}", area, base));
      }
    }
    dutNeighborNames = std::move(namespaced);
  }
  const int numDutNeighbors = static_cast<int>(dutNeighborNames.size());

  /*
   * Generate topology
   */
  XLOG(INFO, "Generating topology...");
  auto maybeTopology = openr::createScaleTopologyFromParams(
      openr::ScaleTopologyParams{
          .type = FLAGS_topology_type,
          .numSpines = FLAGS_num_spines,
          .numLeaves = FLAGS_num_leaves,
          .numSuperSpines = FLAGS_num_super_spines,
          .numPods = FLAGS_num_pods,
          .numPrefixesPerNode = FLAGS_num_prefixes_per_node,
          .numSites = FLAGS_num_sites,
          .generateIpv4Prefixes = FLAGS_generate_ipv4_prefixes,
          .prefixSeed = FLAGS_prefix_seed,
      });
  if (!maybeTopology.has_value()) {
    XLOGF(ERR, "Unknown topology type: {}", FLAGS_topology_type);
    return 1;
  }
  openr::Topology topology = std::move(*maybeTopology);

  /*
   * Multi-area: replicate the base topology into each named area
   * (self-consistent per area, no cross-area links). Mirrors
   * Session::validateAndBuildTopology.
   */
  if (multiArea) {
    try {
      topology =
          openr::TopologyGenerator::replicateAcrossAreas(topology, areas);
    } catch (const std::invalid_argument& ex) {
      XLOGF(ERR, "Invalid --areas={}: {}", FLAGS_areas, ex.what());
      return 1;
    }
  }

  XLOGF(
      INFO,
      "Generated topology: {} routers, {} adjacencies, {} prefixes",
      topology.getRouterCount(),
      topology.getTotalAdjacencyCount(),
      topology.getTotalPrefixCount());

  /*
   * When DUT is a leaf, it takes the place of leaf-0. Remove leaf-0
   * from the topology so there's no duplicate. Strip adjacencies and
   * interfaces that reference leaf-0 from all other routers.
   */
  if (!dutIsSpine) {
    const std::string replacedLeaf = "leaf-0";

    topology.routers.erase(replacedLeaf);
    topology.routerNames.erase(
        std::remove(
            topology.routerNames.begin(),
            topology.routerNames.end(),
            replacedLeaf),
        topology.routerNames.end());

    for (auto& [name, router] : topology.routers) {
      router.adjacencies.erase(
          std::remove_if(
              router.adjacencies.begin(),
              router.adjacencies.end(),
              [&](const openr::VirtualAdjacency& adj) {
                return adj.remoteRouterName == replacedLeaf;
              }),
          router.adjacencies.end());

      router.interfaces.erase(
          std::remove_if(
              router.interfaces.begin(),
              router.interfaces.end(),
              [&](const openr::VirtualInterface& iface) {
                return iface.connectedRouterName == replacedLeaf;
              }),
          router.interfaces.end());
    }

    XLOGF(
        INFO,
        "Removed {} from topology (DUT takes its place). "
        "Now {} routers, {} adjacencies",
        replacedLeaf,
        topology.getRouterCount(),
        topology.getTotalAdjacencyCount());
  }

  const auto [ipv4PrefixCount, ipv6PrefixCount] = countPrefixFamilies(topology);
  XLOGF(
      INFO,
      "Generated advertised prefixes: {} IPv4, {} IPv6",
      ipv4PrefixCount,
      ipv6PrefixCount);

  /*
   * Connect to DUT
   */
  openr::KvStoreThriftInjector injector(FLAGS_dut_host, FLAGS_dut_port);
  openr::DutMonitor monitor(FLAGS_dut_host, FLAGS_dut_port);

  if (!injector.connect()) {
    XLOG(ERR, "Failed to connect to DUT");
    return 1;
  }

  if (!monitor.connect()) {
    XLOG(ERR, "Failed to connect DutMonitor to DUT");
    return 1;
  }

  auto dutNodeName = injector.getDutNodeName();
  XLOGF(INFO, "Connected to DUT: {}", dutNodeName);

  /*
   * Add DUT as a router in the topology so that neighbor adj DBs
   * include the DUT as a neighbor. Decision requires bidirectional
   * adjacency — both sides must report the link. The DUT's own
   * adj DB is created by its LinkMonitor via SparkFaker, but the
   * injected neighbor adj DBs must also list the DUT.
   */
  if (FLAGS_simulate_neighbors && !interfaces.empty()) {
    openr::VirtualRouter dutRouter;
    dutRouter.nodeName = dutNodeName;
    dutRouter.nodeId = kDutNodeId;
    dutRouter.nodeLabel = 0;
    topology.routers.emplace(dutNodeName, std::move(dutRouter));

    int neighborsPerInterface = numDutNeighbors / interfaces.size();
    int neighborIdx = 0;

    for (size_t i = 0; i < interfaces.size(); ++i) {
      const auto& ifName = interfaces[i];
      int neighborsOnThisIf = (i == interfaces.size() - 1)
          ? (numDutNeighbors - neighborIdx)
          : neighborsPerInterface;

      for (int j = 0; j < neighborsOnThisIf && neighborIdx < numDutNeighbors;
           ++j, ++neighborIdx) {
        const auto& neighborName = dutNeighborNames[neighborIdx];
        std::string neighborIfName = fmt::format("{}-to-dut", neighborName);

        auto& neighborRouter = topology.routers.at(neighborName);

        openr::VirtualAdjacency dutAdj;
        dutAdj.localIfName = neighborIfName;
        dutAdj.remoteRouterName = dutNodeName;
        dutAdj.remoteIfName = ifName;
        dutAdj.metric = 1;
        dutAdj.latencyMs = 1;
        neighborRouter.adjacencies.push_back(std::move(dutAdj));
      }
    }

    XLOGF(
        INFO,
        "Added DUT '{}' to topology with {} neighbor->DUT adjacencies",
        dutNodeName,
        numDutNeighbors);
  }

  /*
   * Setup FakeKvStoreManager (per-neighbor KvStore Thrift servers)
   */
  std::unique_ptr<openr::FakeKvStoreManager> kvManager;
  std::vector<std::string> neighborNames;

  if (FLAGS_enable_fake_kvstore && FLAGS_simulate_neighbors) {
    XLOG(INFO, "Setting up FakeKvStoreManager...");

    std::optional<openr::FakeKvStoreTls> tls;
    if (!FLAGS_fake_kvstore_tls_cert.empty()) {
      if (FLAGS_fake_kvstore_tls_ca.empty()) {
        XLOG(
            ERR,
            "--fake_kvstore_tls_ca is required with --fake_kvstore_tls_cert");
        return 1;
      }
      tls = openr::FakeKvStoreTls{
          .certPath = FLAGS_fake_kvstore_tls_cert,
          .keyPath = FLAGS_fake_kvstore_tls_key.empty()
              ? FLAGS_fake_kvstore_tls_cert
              : FLAGS_fake_kvstore_tls_key,
          .caPath = FLAGS_fake_kvstore_tls_ca,
      };
    }
    kvManager = std::make_unique<openr::FakeKvStoreManager>(
        FLAGS_fake_kvstore_base_port, 32, std::move(tls));

    /*
     * Use the centralized neighbor list
     */
    neighborNames = dutNeighborNames;

    /*
     * Build shared KV data from topology
     */
    XLOGF(INFO, "Building KV data for {} neighbors...", neighborNames.size());
    if (multiArea) {
      /*
       * One immutable store per area; each neighbor serves only its own area's
       * keys (mirrors Session::setupFakeKvStore). LinkMonitor owns adj:<dut> on
       * the real DUT, so drop it from every area bucket.
       */
      auto byArea = openr::KvStoreThriftInjector::buildKeyValsByArea(
          topology, FLAGS_num_fake_keys_per_node);
      const auto dutAdjKey = fmt::format("adj:{}", dutNodeName);
      std::map<std::string, std::shared_ptr<const openr::thrift::KeyVals>>
          sharedByArea;
      for (auto& [area, keyVals] : byArea) {
        keyVals.erase(dutAdjKey);
        sharedByArea[area] =
            std::make_shared<const openr::thrift::KeyVals>(std::move(keyVals));
      }
      for (const auto& name : neighborNames) {
        /*
         * By construction every neighbor is a router in the generated topology
         * and its area is one of the replicated --areas, so either lookup
         * missing is a programming error, not a recoverable state; fail loudly
         * instead of throwing an unstructured exception or serving empty KVs.
         */
        auto routerIt = topology.routers.find(name);
        if (routerIt == topology.routers.end()) {
          XLOGF(
              FATAL,
              "Neighbor {} is not a router in the generated topology; its name "
              "must match a replicated --areas node",
              name);
        }
        const auto& nbrArea = routerIt->second.area;
        auto it = sharedByArea.find(nbrArea);
        if (it == sharedByArea.end()) {
          XLOGF(
              FATAL,
              "Neighbor {} is in area '{}' with no KV bucket; its area must be "
              "one of the replicated --areas",
              name,
              nbrArea);
        }
        kvManager->addNeighbor(name, it->second, nbrArea);
      }
    } else {
      auto allKeyVals = openr::KvStoreThriftInjector::buildKeyVals(
          topology, FLAGS_num_fake_keys_per_node);

      /*
       * Remove the DUT's own adj key — LinkMonitor handles that.
       * We only want spine/leaf adj DBs in the shared data.
       */
      allKeyVals.erase(fmt::format("adj:{}", dutNodeName));

      auto sharedKeyVals =
          std::make_shared<const openr::thrift::KeyVals>(std::move(allKeyVals));
      XLOGF(INFO, "Built {} shared keys", sharedKeyVals->size());

      /*
       * Add each neighbor to the manager
       */
      for (const auto& name : neighborNames) {
        kvManager->addNeighbor(name, sharedKeyVals);
      }
    }

    XLOGF(
        INFO,
        "FakeKvStoreManager configured with {} neighbors (ports {}-{})",
        kvManager->getNeighborCount(),
        FLAGS_fake_kvstore_base_port,
        FLAGS_fake_kvstore_base_port + kvManager->getNeighborCount() - 1);
  }

  /*
   * Setup SparkFaker with real I/O (if simulating neighbors)
   */
  std::shared_ptr<openr::SparkFaker> faker;
  std::shared_ptr<openr::RealSparkIo> realIo;

  if (FLAGS_simulate_neighbors && !interfaces.empty()) {
    XLOG(INFO, "Setting up SparkFaker with real network I/O...");

    realIo = std::make_shared<openr::RealSparkIo>();

    /*
     * Distribute neighbors across interfaces
     */
    int neighborsPerInterface = numDutNeighbors / interfaces.size();
    int neighborIdx = 0;

    faker = std::make_shared<openr::SparkFaker>(realIo);

    for (size_t i = 0; i < interfaces.size(); ++i) {
      const auto& ifName = interfaces[i];
      int ifIndex = getIfIndex(ifName);

      if (ifIndex < 0) {
        XLOGF(WARN, "Skipping interface {} (not found)", ifName);
        continue;
      }

      /*
       * Get all link-local addresses of this interface.
       * An interface may have both a configured and an auto-generated
       * (EUI-64) link-local address. Configured addresses are returned
       * first so we prefer them.
       */
      auto ifLinkLocalAddrs = getIfLinkLocalAddrs(ifName);
      if (ifLinkLocalAddrs.empty()) {
        XLOGF(WARN, "Skipping interface {} (no link-local address)", ifName);
        continue;
      }
      const auto& ifLinkLocal = ifLinkLocalAddrs.front();
      if (ifLinkLocalAddrs.size() > 1) {
        XLOGF(
            INFO,
            "Interface {} has {} link-local addresses, using {} (configured addresses preferred over auto-generated EUI-64)",
            ifName,
            ifLinkLocalAddrs.size(),
            ifLinkLocal);
        for (const auto& addr : ifLinkLocalAddrs) {
          XLOGF(INFO, "  - {}", addr);
        }
      }
      const auto v4Addr = openr::resolveNeighborIpv4Addr(ifName);

      /*
       * Add neighbors for this interface
       */
      int neighborsOnThisIf = (i == interfaces.size() - 1)
          ? (numDutNeighbors - neighborIdx)
          : neighborsPerInterface;

      for (int j = 0; j < neighborsOnThisIf && neighborIdx < numDutNeighbors;
           ++j, ++neighborIdx) {
        const auto& neighborName = dutNeighborNames[neighborIdx];
        std::string neighborIfName = fmt::format("{}-to-dut", neighborName);

        /*
         * Use the real link-local IPv6 address of the interface.
         * Each spine is differentiated by its unique thrift ctrl port.
         */
        std::string v6Addr = ifLinkLocal;

        faker->addNeighbor(
            neighborName,
            neighborIfName,
            ifIndex,
            v6Addr,
            ifName,
            ifIndex,
            v4Addr);

        /*
         * Set the per-neighbor ctrl port for KvStore sync
         */
        if (kvManager) {
          uint16_t ctrlPort = kvManager->getPort(neighborName);
          faker->setNeighborCtrlPort(neighborName, ctrlPort);
          XLOGF(DBG2, "Set ctrlPort for {} to {}", neighborName, ctrlPort);
        }

        /*
         * Advertise the neighbor's area in its Spark handshake so the DUT forms
         * the adjacency in the matching area (mirrors
         * Session::setupSparkFaker).
         */
        if (multiArea) {
          faker->setNeighborArea(
              neighborName, topology.getRouter(neighborName).area);
        }

        XLOGF(
            DBG1,
            "Added fake neighbor {} on {} ({})",
            neighborName,
            ifName,
            v6Addr);
      }

      XLOGF(INFO, "Interface {}: {} neighbors", ifName, neighborsOnThisIf);
    }

    XLOGF(
        INFO,
        "SparkFaker configured with {} neighbors across {} interfaces",
        faker->getNeighborCount(),
        interfaces.size());
  }

  /*
   * Inject topology
   */
  if (FLAGS_inject_topology) {
    XLOG(INFO, "Injecting topology into DUT KvStore...");
    auto startTime = std::chrono::steady_clock::now();

    /*
     * Remove the DUT's own adj key from each bucket — LinkMonitor owns it on
     * the real DUT and injecting it would conflict with LinkMonitor's version.
     */
    const auto dutAdjKey = fmt::format("adj:{}", dutNodeName);
    size_t keysInjected = 0;
    if (multiArea) {
      /*
       * One setKvStoreKeyVals RPC per area (mirrors
       * Session::injectInitialTopology).
       */
      auto byArea = openr::KvStoreThriftInjector::buildKeyValsByArea(
          topology, FLAGS_num_fake_keys_per_node);
      openr::KvStoreThriftInjector::retainConfiguredAreas(byArea, areas);
      for (auto& [area, keyVals] : byArea) {
        keyVals.erase(dutAdjKey);
        keysInjected += injector.injectKeyVals(keyVals, area);
      }
    } else {
      auto keyVals = openr::KvStoreThriftInjector::buildKeyVals(
          topology, FLAGS_num_fake_keys_per_node);
      keyVals.erase(dutAdjKey);
      keysInjected = injector.injectKeyVals(keyVals);
    }

    auto endTime = std::chrono::steady_clock::now();
    auto durationMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                          endTime - startTime)
                          .count();

    XLOGF(
        INFO,
        "Injected {} keys in {} ms ({} keys/sec)",
        keysInjected,
        durationMs,
        durationMs > 0 ? (keysInjected * 1000 / durationMs) : 0);
  }

  /*
   * Start FakeKvStoreManager (BEFORE SparkFaker so DUT can connect to us)
   */
  if (kvManager) {
    XLOG(INFO, "Starting FakeKvStoreManager...");
    kvManager->start();
  }

  /*
   * Start SparkFaker (if simulating neighbors)
   */
  if (faker) {
    XLOG(INFO, "Starting SparkFaker...");
    faker->start();
  }

  /*
   * Wait for route computation (if verifying)
   */
  if (FLAGS_verify_routes) {
    XLOG(INFO, "Waiting for route computation...");
    std::this_thread::sleep_for(std::chrono::seconds(5));

    auto routeDb = injector.getRouteDatabase(dutNodeName);
    XLOGF(
        INFO,
        "DUT computed {} unicast routes, {} MPLS routes",
        routeDb.unicastRoutes()->size(),
        routeDb.mplsRoutes()->size());
  }

  /*
   * Main loop
   */
  XLOG(INFO, "=== Scale test running. Press Ctrl+C to stop. ===");
  XLOG(INFO, "Commands: 'down <node>' / 'up <node>'");

  /*
   * Start stdin command reader thread.
   * Commands are queued and processed on the main thread to avoid
   * concurrent access to faker/kvManager/injector.
   */
  std::set<std::string> downedNodes;
  int64_t cmdVersion =
      1; /* initial injection uses version 1, first cmd bumps to 2 */
  std::mutex cmdMutex;
  std::queue<std::string> cmdQueue;
  int commandStopPipe[2]{-1, -1};
  std::thread cmdThread;
  if (::pipe2(commandStopPipe, O_CLOEXEC | O_NONBLOCK) != 0) {
    XLOGF(
        WARN,
        "Failed to create command-reader stop pipe; interactive commands are disabled: {}",
        strerror(errno));
  } else {
    g_commandStopFd.store(commandStopPipe[1], std::memory_order_relaxed);
    cmdThread = std::thread([&]() {
      openr::readCommandsUntilStopped(
          STDIN_FILENO, commandStopPipe[0], [&](std::string line) {
            std::lock_guard<std::mutex> lock(cmdMutex);
            cmdQueue.push(std::move(line));
          });
    });
  }

  auto startTime = std::chrono::steady_clock::now();
  int64_t lastStatsTime = 0;
  int64_t lastFakeKeyBumpTime = 0;
  int64_t fakeKeyVersion = 1;

  while (g_running.load()) {
    std::this_thread::sleep_for(std::chrono::seconds(1));
    if (!g_running.load(std::memory_order_relaxed)) {
      break;
    }

    /*
     * Drain command queue (commands from stdin reader thread)
     */
    {
      std::queue<std::string> pending;
      {
        std::lock_guard<std::mutex> lock(cmdMutex);
        std::swap(pending, cmdQueue);
      }
      while (!pending.empty()) {
        processCommand(
            pending.front(),
            faker.get(),
            kvManager.get(),
            &injector,
            topology,
            dutNodeName,
            downedNodes,
            cmdVersion);
        pending.pop();
      }
    }

    auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
                       std::chrono::steady_clock::now() - startTime)
                       .count();

    if (FLAGS_run_duration_sec > 0 && elapsed >= FLAGS_run_duration_sec) {
      XLOG(INFO, "[SCALE-TEST] Run duration reached, stopping...");
      break;
    }

    /*
     * Periodic fake key version bump (simulates LSP agent)
     */
    if (FLAGS_num_fake_keys_per_node > 0 &&
        FLAGS_fake_key_version_bump_interval_sec > 0 &&
        elapsed - lastFakeKeyBumpTime >=
            FLAGS_fake_key_version_bump_interval_sec) {
      lastFakeKeyBumpTime = elapsed;
      ++fakeKeyVersion;

      auto keyValsByArea = openr::KvStoreThriftInjector::buildFakeKeyValsByArea(
          topology, FLAGS_num_fake_keys_per_node, fakeKeyVersion);
      openr::KvStoreThriftInjector::retainConfiguredAreas(keyValsByArea, areas);
      publishKeyVals(keyValsByArea, &injector, kvManager.get());

      XLOGF(
          INFO, "[SCALE-TEST] Bumped fake key versions to {}", fakeKeyVersion);
    }

    /*
     * Periodic stats every 10 seconds
     */
    if (elapsed - lastStatsTime >= 10) {
      lastStatsTime = elapsed;

      XLOGF(INFO, "\n========== Status at {} seconds ==========", elapsed);

      if (faker) {
        XLOGF(INFO, "{}", faker->getStatsReport());
        XLOGF(DBG1, "{}", faker->getNeighborStatusReport());
      }

      /*
       * Query DUT OpenR counters
       */
      if (monitor.isConnected()) {
        auto counters = monitor.getRegexCounters(
            "process\\.cpu\\.peak_pct|process\\.cpu\\.pct|"
            "process\\.memory\\.rss|"
            "kvstore\\.received_key_vals\\.sum|"
            "kvstore\\.updated_key_vals\\.sum|"
            "kvstore\\.thrift\\.num_flood_pub_success\\.count|"
            "kvstore\\.thrift\\.flood_pub_duration_ms\\.avg|"
            "kvstore\\.thrift\\.finalized_sync_duration_ms\\.avg|"
            "kvstore\\.thrift\\.full_sync_duration_ms\\.avg|"
            "decision\\.route_build_ms\\.avg|"
            "fib\\.route_programming\\.time_ms\\.avg|"
            "decision\\.spf_ms\\.avg|"
            "decision\\.path_build_ms\\.avg|"
            "fib\\.route_sync\\.time_ms|"
            "initialization\\.KVSTORE_SYNCED\\.duration_ms|"
            "initialization\\.INITIALIZED\\.duration_ms|"
            "decision\\.linkstate\\.up\\.propagation_time_ms|"
            "decision\\.linkstate\\.down\\.propagation_time_ms");
        if (!counters.empty()) {
          std::string report = "\n=== DUT OpenR Counters ===\n";
          for (const auto& [name, value] : counters) {
            report += fmt::format("  {}: {}\n", name, value);
          }
          XLOGF(INFO, "{}", report);
        }
      }
    }
  }

  if (g_receivedSignal.load(std::memory_order_relaxed) != 0) {
    XLOG(INFO, "Received interrupt signal, shutting down...");
  }

  /*
   * Final stats
   */
  XLOG(INFO, "\n========== Final Statistics ==========");
  if (faker) {
    XLOGF(INFO, "{}", faker->getStatsReport());
    XLOGF(INFO, "{}", faker->getNeighborStatusReport());
  }

  /*
   * Cleanup
   */
  XLOG(INFO, "[SCALE-TEST] Shutting down...");

  requestShutdown();
  if (cmdThread.joinable()) {
    cmdThread.join();
  }
  g_commandStopFd.store(-1, std::memory_order_relaxed);
  if (commandStopPipe[0] >= 0) {
    ::close(commandStopPipe[0]);
    ::close(commandStopPipe[1]);
  }

  if (faker) {
    faker->stop();
  }

  if (kvManager) {
    kvManager->stop();
  }

  monitor.disconnect();
  injector.disconnect();

  XLOG(INFO, "[SCALE-TEST] Scale test complete.");
  usageLogger.recordExit();
  return 0;
}
