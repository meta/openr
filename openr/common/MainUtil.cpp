/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include "openr/common/MainUtil.h"

#include <algorithm>

#include <wangle/acceptor/Acceptor.h>

namespace openr {

bool
waitForFibService(const folly::EventBase& signalHandlerEvb, int port) {
  auto waitForFibStart = std::chrono::steady_clock::now();
  auto switchState = thrift::SwitchRunState::UNINITIALIZED;
  folly::EventBase evb;
  std::unique_ptr<openr::thrift::FibServiceAsyncClient> client;

  /*
   * Blocking wait with 2 conditions:
   *  - signalHandlerEvb is still running, aka, NO SIGINT/SIGQUIT/SIGTERM
   *  - switch is NOT ready to accept thrift request, aka, NOT CONFIGURED
   */
  while (signalHandlerEvb.isRunning() &&
         thrift::SwitchRunState::CONFIGURED != switchState) {
    openr::Fib::createFibClient(evb, client, port);
    try {
      switchState = client->sync_getSwitchRunState();
    } catch (const std::exception&) {
    }
    // sleep override
    std::this_thread::sleep_for(std::chrono::seconds(1));
    XLOGF(INFO, "Waiting for FibService to come up via port: {}", port);
  }

  // signalHandlerEvb is terminated. Prepare for exit.
  if (thrift::SwitchRunState::CONFIGURED != switchState) {
    auto timeElapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                           std::chrono::steady_clock::now() - waitForFibStart)
                           .count();
    XLOGF(INFO, "Termination signal received. Waited for {}ms", timeElapsed);
    return false;
  }

  auto waitMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                    std::chrono::steady_clock::now() - waitForFibStart)
                    .count();
  XLOGF(INFO, "FibService is up on port {}. Waited for {}ms", port, waitMs);

  return true;
}

void
addQueueToWatchdog(
    Watchdog* FOLLY_NULLABLE watchdog,
    messaging::ReplicateQueueBase& queue,
    const std::string& name) {
  if (watchdog) {
    watchdog->addQueue(queue, name);
  }
}

std::shared_ptr<apache::thrift::ThriftServer>
setUpThriftServer(
    std::shared_ptr<const Config> config,
    std::shared_ptr<openr::OpenrCtrlHandler>& handler,
    std::shared_ptr<wangle::SSLContextConfig> sslContext) {
  const auto port = *config->getThriftServerConfig().openr_ctrl_port();
  return setUpThriftServer(
      std::move(config), handler, std::move(sslContext), port);
}

std::shared_ptr<apache::thrift::ThriftServer>
setUpThriftServer(
    std::shared_ptr<const Config> config,
    std::shared_ptr<apache::thrift::AsyncProcessorFactory> handler,
    std::shared_ptr<wangle::SSLContextConfig> sslContext,
    int32_t port) {
  CHECK(handler);
  auto server = std::make_shared<apache::thrift::ThriftServer>();
  server->setInterface(handler);
  server->setNumIOWorkerThreads(1);
  /*
   * Keep one CPU worker until all attached handlers are audited for
   * concurrent request execution.
   */
  server->setNumCPUWorkerThreads(1);
  // Enable TOS reflection on the server socket
  server->setTosReflect(true);
  server->setPort(port);
  // Set workers join timeout
  server->setWorkersJoinTimeout(
      std::chrono::seconds{
          *config->getThriftServerConfig().workers_join_timeout()});
  /*
   * Set the time the thrift requests are allowed to stay on the queue.
   * (if not set explicitly, the default value is 100ms)
   */
  server->setQueueTimeout(Constants::kThriftServerQueueTimeout);

  // Setup TLS
  if (config->isSecureThriftServerEnabled()) {
    setupThriftServerTls(
        *server,
        config->getSSLThriftPolicy(),
        config->getSSLSeedPath(),
        sslContext);
  }
  return server;
}

std::shared_ptr<OpenrIngressKvStoreBackpressure>
createOpenrIngressKvStoreBackpressure() {
  static_assert(
      Constants::kOpenrIngressKvStoreResumeBelowGlobalBytes <=
      Constants::kOpenrIngressKvStorePauseAboveGlobalBytes);
  static_assert(
      Constants::kOpenrIngressKvStoreMaxPauseDuration <
      Constants::kServiceProcTimeout);
  return std::make_shared<OpenrIngressKvStoreBackpressure>(
      OpenrIngressKvStoreLimits{
          .pauseAboveGlobalBytes =
              Constants::kOpenrIngressKvStorePauseAboveGlobalBytes,
          .resumeBelowGlobalBytes =
              Constants::kOpenrIngressKvStoreResumeBelowGlobalBytes,
          .maxPauseDuration = Constants::kOpenrIngressKvStoreMaxPauseDuration,
          .queuedPeerLimitBytes =
              Constants::kOpenrIngressKvStoreQueuedPeerLimitBytes,
      });
}

void
configureKvStorePeerThriftServerMemoryLimits(
    apache::thrift::ThriftServer& server,
    std::shared_ptr<OpenrIngressKvStoreBackpressure>
        openrIngressKvStoreBackpressure) {
  /*
   * This server has one IO worker, so every peer connection draws from the
   * same ingress-memory counter. fbthrift stops reading from and drains/closes
   * the connection delivering the payload whose accounting increment crosses
   * the limit, even if other connections hold most of the accounted memory.
   * It does not wait for memory to become available and resume reading, so
   * this is connection-level load shedding rather than per-peer fairness or
   * sustained TCP backpressure.
   */
  server.setIngressMemoryLimit(
      Constants::kThriftIngressKvStoreGlobalLimitBytes);
  server.setMinPayloadSizeToEnforceIngressMemoryLimit(0);

  /*
   * serve() appends the default Rocket routing handler after this one, and
   * the first handler that accepts a connection owns it.
   */
  openrIngressKvStoreBackpressure->installRequestPile(server);
  server.addRoutingHandler(
      std::make_unique<KvStorePeerRoutingHandler>(
          server, std::move(openrIngressKvStoreBackpressure)));
}

void
configureCtrlThriftServerLimits(apache::thrift::ThriftServer& server) {
  static_assert(
      Constants::kOpenrCtrlThriftEgressBackpressureThresholdBytes <
      Constants::kOpenrCtrlThriftEgressMemoryLimitBytes);
  server.setMaxConnections(Constants::kOpenrCtrlThriftMaxConnections);
  server.setMaxRequests(Constants::kOpenrCtrlThriftMaxRequests);
  server.setSocketWriteTimeout(Constants::kOpenrCtrlThriftSocketWriteTimeout);
  server.setEgressMemoryLimit(
      Constants::kOpenrCtrlThriftEgressMemoryLimitBytes);
  server.setEgressBufferBackpressureThreshold(
      Constants::kOpenrCtrlThriftEgressBackpressureThresholdBytes);
}

void
configureKvStoreStreamLimits(apache::thrift::ThriftServer& server) {
  static_assert(
      Constants::kKvStoreStreamSendQuotaBytes <
      Constants::kOpenrCtrlThriftEgressMemoryLimitBytes);
  // The quota lowers, never raises, the threshold of the server limits.
  static_assert(
      Constants::kKvStoreStreamSendQuotaBytes <=
      Constants::kOpenrCtrlThriftEgressBackpressureThresholdBytes);
  server.setEgressBufferBackpressureThreshold(
      Constants::kKvStoreStreamSendQuotaBytes);
}

void
dropThriftServerConnections(apache::thrift::ThriftServer& server) {
  server.forEachWorker([](wangle::Acceptor* acceptor) {
    acceptor->getEventBase()->runInEventBaseThreadAndWait(
        [acceptor]() { acceptor->dropAllConnections(); });
  });
}

void
endCtrlStreams(
    OpenrCtrlHandler& handler,
    const std::vector<apache::thrift::ThriftServer*>& servers) {
  /*
   * Both registries share one grace period. A paused stream may need connection
   * teardown even though closeAll() already discarded its application backlog.
   */
  const auto deadline = std::chrono::steady_clock::now() +
      Constants::kKvStoreStreamShutdownGracePeriod;
  if (handler.waitForKvStoreStreamsToEnd(
          Constants::kKvStoreStreamShutdownGracePeriod) &&
      handler.waitForFibStreamsToEnd(
          std::max(
              std::chrono::milliseconds(0),
              std::chrono::duration_cast<std::chrono::milliseconds>(
                  deadline - std::chrono::steady_clock::now())))) {
    return;
  }
  XLOGF(
      WARNING,
      "[Exit] {} KvStore and {} FIB stream(s) still open {}ms after stop(): closing the "
      "OpenrCtrl connections",
      handler.getNumOpenKvStoreStreams(),
      handler.getNumOpenFibStreams(),
      Constants::kKvStoreStreamShutdownGracePeriod.count());
  for (auto* server : servers) {
    dropThriftServerConnections(*server);
  }
}

void
configureCtrlThriftServer(
    const Config& config, apache::thrift::ThriftServer& server) {
  if (!config.isCtrlThriftServerLimitsEnabled()) {
    return;
  }
  configureCtrlThriftServerLimits(server);
  // After the server limits: the send quota overrides their threshold.
  configureKvStoreStreamLimits(server);
}

void
waitTillStart(std::shared_ptr<apache::thrift::ThriftServer> server) {
  while (true) {
    auto evb = server->getServeEventBase();
    if (evb != nullptr && evb->isRunning()) {
      break;
    }
    std::this_thread::yield();
  }
}

} // namespace openr
