/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/ScaleTestServerHandler.h>

#include <stdexcept>
#include <utility>

#include <folly/logging/xlog.h>

namespace openr {

namespace {

/*
 * Default fb303 counter regex used by the legacy ScaleTestServer.cpp tick
 * loop. Surfaced when callers do not supply a regexFilter.
 */
constexpr auto kDefaultCounterRegex =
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
    "decision\\.linkstate\\.down\\.propagation_time_ms";

thrift::NotRunningError
makeNotRunning() {
  thrift::NotRunningError e;
  e.message() = "No session is currently running";
  return e;
}

thrift::StreamClientError
makeStreamClientError(std::string message) {
  thrift::StreamClientError e;
  e.message() = std::move(message);
  return e;
}

thrift::AlreadyRunningError
makeAlreadyRunning() {
  thrift::AlreadyRunningError e;
  e.message() = "A session is already running; stopTest first";
  return e;
}

} // namespace

int
ScaleTestServerHandler::portsPerSession() {
  // Flat advance to dodge TIME_WAIT collisions across rapid stop/start cycles.
  return 1000;
}

std::shared_ptr<Session>
ScaleTestServerHandler::snapshot() const {
  return *session_.rlock();
}

void
ScaleTestServerHandler::sync_startTest(
    std::unique_ptr<thrift::ScaleTestConfig> config) {
  /*
   * Fast reject BEFORE reserving a port or doing any DUT-visible work.
   * Session::start() is not a dry run — it connects to and injects KvStore keys
   * into the real DUT and binds ports. Without this pre-check, a second/stray
   * startTest would run that full setup against the SAME DUT (corrupting the
   * active session's view) and leak its reserved port, only to then throw
   * AlreadyRunningError. Re-checked under wlock at publish below to close the
   * (single-operator-unlikely) start/start race.
   */
  if (*session_.rlock()) {
    throw makeAlreadyRunning();
  }

  // Reserve a unique base port for this candidate.
  const int basePort =
      nextBasePort_.fetch_add(portsPerSession(), std::memory_order_relaxed);

  /*
   * Build + start the candidate OUTSIDE the daemon lock. start() may throw
   * thrift::SetupError, which propagates back to the caller untouched; the
   * candidate is then destroyed without ever being published.
   */
  auto candidate = std::make_shared<Session>(*config, basePort);
  candidate->start();

  /*
   * Publish under wlock, re-checking in case another startTest won the race
   * after our fast read above.
   */
  auto wlocked = session_.wlock();
  if (*wlocked) {
    throw makeAlreadyRunning();
  }
  *wlocked = std::move(candidate);
}

void
ScaleTestServerHandler::sync_stopTest() {
  /*
   * Move the shared_ptr out under wlock, release the lock, THEN drop the
   * local. This lets the Session dtor (which may block on scheduler/spark
   * shutdown) run without holding the daemon lock.
   *
   * Note: stopTest is NOT a hard barrier. An operation that already took a
   * snapshot() before this call keeps the Session alive via the refcount and
   * may still complete against it after stopTest returns (no use-after-free —
   * Session's per-op methods are internally locked). This is acceptable for the
   * single-operator scale harness; if strict stop semantics are ever needed,
   * add a "stopping" flag that rejects new ops once stopTest begins.
   */
  std::shared_ptr<Session> victim;
  {
    auto wlocked = session_.wlock();
    if (!*wlocked) {
      throw makeNotRunning();
    }
    victim = std::move(*wlocked); // moved-from shared_ptr is left empty
  }
  // victim destructed here, lock-free.
}

void
ScaleTestServerHandler::sync_getTestStatus(thrift::TestStatus& out) {
  auto snap = snapshot();
  if (!snap) {
    out.running() = false;
    return;
  }
  out = snap->getStatus();
}

void
ScaleTestServerHandler::sync_listNodes(std::vector<std::string>& out) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  out = snap->listNodes();
}

int64_t
ScaleTestServerHandler::sync_advertisePrefix(
    std::unique_ptr<std::string> nodeName,
    std::unique_ptr<std::string> area,
    std::unique_ptr<thrift::PrefixEntry> prefix) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  return snap->advertisePrefix(*nodeName, *area, *prefix);
}

int64_t
ScaleTestServerHandler::sync_withdrawPrefix(
    std::unique_ptr<std::string> nodeName,
    std::unique_ptr<std::string> area,
    std::unique_ptr<thrift::IpPrefix> prefix) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  return snap->withdrawPrefix(*nodeName, *area, *prefix);
}

void
ScaleTestServerHandler::sync_seedFakePeerKey(
    std::unique_ptr<thrift::FakePeerKey> key,
    std::unique_ptr<thrift::Value> value) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->seedFakePeerKey(*key, std::move(*value));
}

void
ScaleTestServerHandler::sync_refreshFakePeerKey(
    std::unique_ptr<thrift::FakePeerKey> key,
    std::unique_ptr<thrift::FakePeerTtlRefresh> refresh) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->refreshFakePeerKey(*key, *refresh);
}

void
ScaleTestServerHandler::sync_expireFakePeerKey(
    std::unique_ptr<thrift::FakePeerKey> key) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->expireFakePeerKey(*key);
}

void
ScaleTestServerHandler::sync_armFakePeerReply(
    std::unique_ptr<thrift::FakePeerKvStoreAction> action,
    thrift::FakePeerKvStoreReply reply) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->armFakePeerReply(*action, reply);
}

void
ScaleTestServerHandler::sync_releaseFakePeerReply(
    std::unique_ptr<thrift::FakePeerKvStoreAction> action) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->releaseFakePeerReply(*action);
}

void
ScaleTestServerHandler::sync_getFakePeerRequests(
    std::vector<thrift::FakePeerKvStoreRequest>& out,
    std::unique_ptr<std::string> peerName,
    std::unique_ptr<std::string> area) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  out = snap->getFakePeerRequests(*peerName, *area);
}

void
ScaleTestServerHandler::sync_downNode(std::unique_ptr<std::string> nodeName) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->downNode(*nodeName);
}

void
ScaleTestServerHandler::sync_upNode(std::unique_ptr<std::string> nodeName) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->upNode(*nodeName);
}

void
ScaleTestServerHandler::sync_downLink(
    std::unique_ptr<std::string> localNode,
    std::unique_ptr<std::string> remoteNode) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->downLink(*localNode, *remoteNode);
}

void
ScaleTestServerHandler::sync_upLink(
    std::unique_ptr<std::string> localNode,
    std::unique_ptr<std::string> remoteNode) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->upLink(*localNode, *remoteNode);
}

void
ScaleTestServerHandler::sync_setLinkState(
    std::unique_ptr<thrift::LinkRef> link, bool up) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->setLinkState(*link, up);
}

void
ScaleTestServerHandler::sync_flapLinkRef(
    std::unique_ptr<thrift::LinkRef> link, int32_t cycles, int32_t intervalMs) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->flapLinkRef(*link, cycles, intervalMs);
}

void
ScaleTestServerHandler::sync_setLinkMetric(
    std::unique_ptr<thrift::LinkRef> link, int32_t metric) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->setLinkMetric(*link, metric);
}

void
ScaleTestServerHandler::sync_downNodes(
    std::unique_ptr<std::vector<std::string>> nodeNames) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->downNodes(*nodeNames);
}

void
ScaleTestServerHandler::sync_upNodes(
    std::unique_ptr<std::vector<std::string>> nodeNames) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->upNodes(*nodeNames);
}

void
ScaleTestServerHandler::sync_downLinks(
    std::unique_ptr<std::vector<thrift::LinkRef>> links) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->downLinks(*links);
}

void
ScaleTestServerHandler::sync_upLinks(
    std::unique_ptr<std::vector<thrift::LinkRef>> links) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->upLinks(*links);
}

void
ScaleTestServerHandler::sync_flapLink(
    std::unique_ptr<std::string> localNode,
    std::unique_ptr<std::string> remoteNode,
    int32_t cycles,
    int32_t intervalMs) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  // Fire-and-forget: flapLink validates synchronously then returns immediately.
  snap->flapLink(*localNode, *remoteNode, cycles, intervalMs);
}

void
ScaleTestServerHandler::sync_flapLinks(
    std::unique_ptr<std::vector<thrift::LinkRef>> links,
    int32_t cycles,
    int32_t intervalMs) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->flapLinks(*links, cycles, intervalMs);
}

void
ScaleTestServerHandler::sync_getDutCounters(
    std::map<std::string, int64_t>& out,
    std::unique_ptr<std::string> regexFilter) {
  const auto regex = (regexFilter && !regexFilter->empty())
      ? *regexFilter
      : std::string(kDefaultCounterRegex);
  auto snap = snapshot();
  if (!snap) {
    // Without a session, read the DUT of the stream clients, if any.
    readStreamClientsDutCounters(out, regex);
    return;
  }
  auto monitor = snap->getDutMonitor();
  /*
   * snap goes out of scope here; we hold only `monitor` for the (potentially
   * long) blocking thrift call below. Daemon lock was never held.
   */
  if (!monitor) {
    return;
  }
  out = monitor->getRegexCounters(regex);
}

void
ScaleTestServerHandler::readStreamClientsDutCounters(
    std::map<std::string, int64_t>& out, const std::string& regex) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    // Empty map for "not running" — counters are best-effort observability.
    return;
  }
  auto counters = (*clients)->getDutCounters(regex);
  if (counters.hasException()) {
    XLOGF(
        WARNING,
        "Cannot read the DUT counters of the stream clients: {}",
        counters.exception().what());
    return;
  }
  out = std::move(*counters);
}

void
ScaleTestServerHandler::sync_getNeighborStats(thrift::NeighborStats& out) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  out = snap->getNeighborStats();
}

void
ScaleTestServerHandler::sync_configureSparkPeer(
    std::unique_ptr<std::string> nodeName,
    std::unique_ptr<thrift::SparkPeerControls> controls) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->configureSparkPeer(*nodeName, *controls);
}

void
ScaleTestServerHandler::sync_restartSparkPeer(
    std::unique_ptr<std::string> nodeName, int32_t downtimeMs) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  snap->restartSparkPeer(*nodeName, downtimeMs);
}

void
ScaleTestServerHandler::sync_verifyRoutes(thrift::RouteCounts& out) {
  auto snap = snapshot();
  if (!snap) {
    throw makeNotRunning();
  }
  out = snap->verifyRoutes();
}

void
ScaleTestServerHandler::sync_startStreamClients(
    std::unique_ptr<thrift::StreamClientsConfig> config) {
  if (!config->dut()->host().has_value()) {
    auto snap = snapshot();
    if (!snap) {
      throw makeStreamClientError(
          "StreamClientsConfig.dut.host must be set when no session runs");
    }
    config->dut() = *snap->getStatus().activeConfig()->dut();
  }
  auto clients = streamClients_.wlock();
  if (*clients) {
    thrift::AlreadyRunningError e;
    e.message() = "Stream clients are running; stopStreamClients first";
    throw e;
  }
  try {
    *clients = std::make_unique<KvStoreStreamClients>(*config);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

void
ScaleTestServerHandler::sync_changeStreamSubscribers(
    std::unique_ptr<thrift::StreamSubscriberChange> change) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    (*clients)->change(*change);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

void
ScaleTestServerHandler::sync_stopStreamClients() {
  std::unique_ptr<KvStoreStreamClients> stopped;
  {
    auto clients = streamClients_.wlock();
    if (!*clients) {
      throw makeStreamClientError("Stream clients are not running");
    }
    stopped = std::move(*clients);
  }
  // The destructor joins the clients outside the lock.
}

void
ScaleTestServerHandler::sync_getStreamClientsStats(
    thrift::StreamClientsStats& out) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    out.running() = false;
    return;
  }
  out = (*clients)->getStats();
}

void
ScaleTestServerHandler::sync_getInitialStreamSnapshot(
    thrift::StreamInitialSnapshot& out, int32_t subscriberId) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    out = (*clients)->getInitialSnapshot(subscriberId);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

void
ScaleTestServerHandler::sync_getStreamOverflowRecovery(
    thrift::StreamOverflowRecovery& out, int32_t subscriberId) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    out = (*clients)->getOverflowRecovery(subscriberId);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

int64_t
ScaleTestServerHandler::sync_armStreamExpectation(
    std::unique_ptr<thrift::StreamExpectation> spec) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    return (*clients)->armExpectation(*spec);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

int64_t
ScaleTestServerHandler::sync_armStreamSequenceExpectation(
    std::unique_ptr<thrift::StreamSequenceExpectation> spec) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    return (*clients)->armSequenceExpectation(*spec);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

int64_t
ScaleTestServerHandler::sync_armFibStreamSequenceExpectation(
    std::unique_ptr<thrift::FibStreamSequenceExpectation> spec) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    return (*clients)->armFibSequenceExpectation(*spec);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

thrift::StreamExpectationStatus
ScaleTestServerHandler::sync_getStreamExpectationStatus(
    int32_t subscriberId, int64_t id) {
  auto clients = streamClients_.rlock();
  if (!*clients) {
    throw makeStreamClientError("Stream clients are not running");
  }
  try {
    return (*clients)->getExpectationStatus(subscriberId, id);
  } catch (const std::invalid_argument& ex) {
    throw makeStreamClientError(ex.what());
  }
}

} // namespace openr
