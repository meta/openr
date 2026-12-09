/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <vector>

#include <folly/CppAttributes.h>
#include <folly/logging/xlog.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>

#include <openr/common/OpenrEventBase.h>
#include <openr/common/Util.h>
#include <openr/config/Config.h>
#include <openr/ctrl-server/OpenrCtrlHandler.h>
#include <openr/fib/Fib.h>
#include <openr/kvstore/KvStorePeerIngressLimit.h>
#include <openr/watchdog/Watchdog.h>

namespace openr {

bool waitForFibService(const folly::EventBase& signalHandlerEvb, int port);

/**
 * Start an EventBase in a thread, maintain order of thread creation and
 * returns raw pointer of Derived class.
 */
template <typename T>
T*
startEventBase(
    std::vector<std::thread>& allThreads,
    std::vector<std::unique_ptr<OpenrEventBase>>& orderedEvbs,
    Watchdog* watchdog,
    const std::string& name,
    std::unique_ptr<T> evbT) {
  CHECK(evbT);
  auto t = evbT.get();
  auto evb = std::unique_ptr<OpenrEventBase>(
      reinterpret_cast<OpenrEventBase*>(evbT.release()));
  evb->setEvbName(name);

  // Start a thread
  allThreads.emplace_back(std::thread([evb = evb.get(), name]() noexcept {
    XLOGF(INFO, "Starting {} thread ...", name);
    folly::setThreadName(name);
    evb->run();
    XLOGF(INFO, "[Exit] Successfully stopped {} thread.", name);
  }));
  evb->waitUntilRunning();

  // Add to watchdog
  if (watchdog) {
    watchdog->addEvb(evb.get());
  }

  /*
   * Emplace evb into ordered list of evbs. So that we can destroy
   * them in revserse order of their creation.
   */
  orderedEvbs.emplace_back(std::move(evb));

  return t;
}

/**
 * Register `queue` with `watchdog` under `name`. Do nothing when `watchdog` is
 * null. The watchdog is null when enable_watchdog is false or unset. This
 * mirrors startEventBase(), which skips addEvb() for a null watchdog.
 */
void addQueueToWatchdog(
    Watchdog* FOLLY_NULLABLE watchdog,
    messaging::ReplicateQueueBase& queue,
    const std::string& name);

std::shared_ptr<apache::thrift::ThriftServer> setUpThriftServer(
    std::shared_ptr<const Config> config,
    std::shared_ptr<openr::OpenrCtrlHandler>& handler,
    std::shared_ptr<wangle::SSLContextConfig> sslContext);

std::shared_ptr<apache::thrift::ThriftServer> setUpThriftServer(
    std::shared_ptr<const Config> config,
    std::shared_ptr<apache::thrift::AsyncProcessorFactory> handler,
    std::shared_ptr<wangle::SSLContextConfig> sslContext,
    int32_t port);

/**
 * Create Open/R's TCP backpressure for the KvStore peer server.
 */
std::shared_ptr<OpenrIngressKvStoreBackpressure>
createOpenrIngressKvStoreBackpressure();

/**
 * Apply the aggregate ingress-memory bound to the dedicated KvStore peer
 * server on port 2028. All peer connections share the 128 MiB budget; this
 * does not reserve a per-peer share or identify the largest consumer.
 *
 * Peer connections are paused through openrIngressKvStoreBackpressure first,
 * so the bound only closes connections that backpressure did not hold back.
 * Also shortens how long stopping the server waits for in-flight requests.
 * Call before serve().
 *
 * Do not apply these settings to the OpenrCtrl server on port 2018.
 */
void configureKvStorePeerThriftServerMemoryLimits(
    apache::thrift::ThriftServer& server,
    std::shared_ptr<OpenrIngressKvStoreBackpressure>
        openrIngressKvStoreBackpressure);

/**
 * Bound the OpenrCtrl server on port 2018: cap connections, in-flight requests
 * and queued egress bytes, and close stalled connections. Call before serve().
 * Do not apply to the KvStore peer server.
 */
void configureCtrlThriftServerLimits(apache::thrift::ThriftServer& server);

/**
 * Apply the KvStore stream send quota to the OpenrCtrl server on port 2018.
 * Call before serve() and after configureCtrlThriftServerLimits(), whose
 * backpressure threshold the quota overrides. Do not apply to the KvStore peer
 * server. Main uses configureCtrlThriftServer(), which keeps that order.
 */
void configureKvStoreStreamLimits(apache::thrift::ThriftServer& server);

/**
 * With enable_ctrl_thrift_server_limits set in `config`, apply
 * configureCtrlThriftServerLimits() and then configureKvStoreStreamLimits(),
 * so the 2 MiB send quota overrides the 8 MiB backpressure threshold. Without
 * the knob, the server keeps the Thrift defaults. Call before serve() on every
 * OpenrCtrl server (port 2018). Do not apply to the KvStore peer server.
 */
void configureCtrlThriftServer(
    const Config& config, apache::thrift::ThriftServer& server);

/*
 * Closes every connection of `server` at once, on its IO threads. Call from a
 * thread that is not one of them.
 */
void dropThriftServerConnections(apache::thrift::ThriftServer& server);

/*
 * Call after `handler.stop()` and before the OpenrCtrl `servers` stop. Waits
 * Constants::kKvStoreStreamShutdownGracePeriod for the KvStore and FIB streams
 * to end. Then, if a stream is still open, closes the connections of `servers`:
 * Thrift does not pull a stream it paused again, and the open connection would
 * keep ThriftServer::stop() waiting past workers_join_timeout.
 */
void endCtrlStreams(
    OpenrCtrlHandler& handler,
    const std::vector<apache::thrift::ThriftServer*>& servers);

void waitTillStart(std::shared_ptr<apache::thrift::ThriftServer> server);

} // namespace openr
