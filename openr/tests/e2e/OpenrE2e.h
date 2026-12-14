/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <openr/tests/e2e/TopologyTypes.h>

namespace folly {
class IPAddress;
}

namespace openr {
class FakeKvStoreHandler;
namespace thrift {
class SparkHelloPacket;
}
} // namespace openr

namespace openr::e2e {

class EventBaseProcessingPause;
using FibProcessingPause = EventBaseProcessingPause;
class Topology;

class OpenrE2eLab final {
 public:
  using ConfigCustomizer = std::function<void(thrift::OpenrConfig&)>;
  using SparkEgressPacer = std::function<bool(thrift::SparkHelloPacket&)>;
  using SparkIngressObserver =
      std::function<void(const folly::IPAddress&, const std::string&)>;
  explicit OpenrE2eLab(
      std::string nodeName, ConfigCustomizer customizeConfig = {});
  explicit OpenrE2eLab(const Topology& topology);
  ~OpenrE2eLab();

  OpenrE2eLab(const OpenrE2eLab&) = delete;
  OpenrE2eLab& operator=(const OpenrE2eLab&) = delete;

  /*
   * The optional handler serves KvStore. The pacer can withhold or forward
   * valid Spark packets on the mock wire for this peer.
   */
  void addPeer(
      const std::string& name,
      std::shared_ptr<FakeKvStoreHandler> kvStoreHandler = {},
      SparkEgressPacer paceSpark = {},
      SparkIngressObserver observeSpark = {});
  void start();
  void stop();
  uint16_t controlPort() const;

  void advertisePrefix(const std::string& peer, const std::string& cidr);
  void advertisePrefix(
      const std::string& node, const std::string& cidr, PrefixOptions options);
  void withdrawPrefix(const std::string& peer, const std::string& cidr);
  void withdrawPrefix(
      const std::string& node,
      const std::string& cidr,
      const PrefixOptions& options);
  void advertiseLocalPrefix(const std::string& cidr);
  void withdrawLocalPrefix(const std::string& cidr);
  void setLinkUp(const std::string& peer, bool isUp);
  void setInterfaceAddress(
      const std::string& peer, const std::string& address, bool isPresent);
  // Change the authoritative mock Netlink dump without sending a notification.
  void failNetlinkLinkDumps();
  bool awaitNetlinkLinkDumpFailure(std::chrono::milliseconds timeout);
  void restoreNetlinkDumpWithAddressReplacement(
      const std::string& peer,
      const std::string& oldAddress,
      const std::string& newAddress);
  void restartPeerDiscovery(const std::string& peer);
  // Change Spark transmission only. Keep carrier and KvStore up.
  void setPeerSparkAvailable(const std::string& peer, bool available);
  void setLinkState(const std::string& link, bool isUp);
  void setPeerState(const std::string& node, bool isUp);
  void beginPeerGracefulRestart(const std::string& peer);
  void resumePeerSpark(const std::string& peer);
  // Set the hold bit on the synthetic peer's outgoing Spark heartbeats.
  void setPeerHoldAdjacency(const std::string& peer, bool hold);
  // An empty state expects the neighbor to be absent.
  bool awaitNeighborState(
      const std::string& peer,
      const std::string& state,
      std::chrono::milliseconds timeout);
  void setPartition(const std::vector<std::string>& links, bool isPartitioned);
  void restartFibService();
  void setFibServiceAvailable(bool isAvailable);
  // Reject route writes before or after startup. Keepalive remains available.
  void setFibServiceWriteHealthy(bool isHealthy);

  // Set the mock FibService's prefix-specific fault before or after startup.
  void setFibServiceRejectedPrefixes(const std::vector<std::string>& prefixes);
  // Fail one stale deletion in the next processed sync if the named route is
  // installed and omitted from the desired snapshot.
  void failNextFibServiceStaleSyncDelete(const std::string& cidr);

  struct FibServiceCall {
    std::string_view method;
    std::int16_t clientId;
    bool accepted; // The mock accepted the entire request.
    std::vector<std::string> prefixes;
    std::vector<std::string> acceptedPrefixes{};
    // Populated only for typed PlatformFibUpdateError results.
    std::vector<std::string> failedAddPrefixes{};
    std::vector<std::string> failedDeletePrefixes{};
    std::vector<thrift::UnicastRoute> routes{};
    std::optional<std::string> retainedStaleSyncDelete{};
    std::chrono::steady_clock::time_point completedAt{};
  };

  // Start before or after lab startup. Starting again discards buffered calls.
  void startFibServiceObservation();
  // Read the next unicast write. Return nullopt on timeout; throw on overflow.
  std::optional<FibServiceCall> awaitFibServiceCall(
      std::chrono::milliseconds timeout);
  void setLinkMetric(const std::string& peer, std::int32_t metric);
  void setLinkMetric(
      const std::string& link,
      const std::string& endpoint,
      std::int32_t metric);
  void setLinkOverload(
      const std::string& link, const std::string& endpoint, bool overloaded);
  void setNodeOverload(const std::string& node, bool overloaded);
  void clearLinkMetric(const std::string& peer);

  bool awaitAdjacency(
      const std::string& peer, bool isUp, std::chrono::milliseconds timeout);
  bool awaitPeerPrefix(
      const std::string& peer,
      const std::string& cidr,
      bool isAdvertised,
      std::chrono::milliseconds timeout);
  bool awaitProgrammedRoute(
      const std::string& cidr,
      const std::vector<std::string>& viaPeers,
      std::chrono::milliseconds timeout);
  bool awaitRouteAbsent(
      const std::string& cidr, std::chrono::milliseconds timeout);
  bool awaitComputedRoute(
      const std::string& cidr, std::chrono::milliseconds timeout);
  bool awaitComputedRouteAbsent(
      const std::string& cidr, std::chrono::milliseconds timeout);

  // Software-only: hold Fib dispatch before the next platform request.
  // Destroy the token before tearing down the lab. The pause is deadline-bound.
  [[nodiscard]] std::shared_ptr<FibProcessingPause> pauseFibProcessingForTest(
      std::chrono::milliseconds timeout);
  // Software only. Release this hold before stopping the graph.
  [[nodiscard]] std::shared_ptr<EventBaseProcessingPause>
  holdControlPublicationReaderForTest(std::chrono::milliseconds timeout);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace openr::e2e
