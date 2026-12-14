/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <atomic>
#include <chrono>
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/scale/SparkIoInterface.h>
#include <openr/tests/scale/if/gen-cpp2/ScaleTestServer_types.h>

namespace openr {

/*
 * Forward declaration for backward compatibility
 */
class MockIoProvider;

/*
 * SparkFaker - Fakes Spark neighbors for DUT testing
 *
 * This class generates Spark hello/handshake/heartbeat packets to make
 * a DUT believe it has real neighbors, without running actual OpenR instances.
 *
 * Each fake neighbor is a state machine that follows Spark protocol:
 * IDLE -> WARM -> NEGOTIATE -> ESTABLISHED
 *
 * Usage:
 *   auto faker = std::make_shared<SparkFaker>(mockIoProvider);
 *   faker->addNeighbor("spine-0", "spine-0-to-dut", 100, "fe80::1");
 *   faker->start();
 *
 *   // DUT will now see "spine-0" as a real Spark neighbor
 */
class SparkFaker {
 private:
  using Clock = std::chrono::steady_clock;
  using Milliseconds = std::chrono::milliseconds;

  struct PacketControl {
    bool enabled{true};
    int32_t dropNext{0};
  };

  struct PeerControls {
    PacketControl hello;
    PacketControl handshake;
    PacketControl heartbeat;
    Milliseconds holdTime{30000};
    Milliseconds gracefulRestartTime{30000};
    std::optional<Milliseconds> helloInterval;
    std::optional<Milliseconds> heartbeatInterval;
    bool holdAdjacency{false};
    std::optional<folly::IPAddressV4> transportV4;
    std::optional<folly::IPAddressV6> transportV6;
    bool receiveEnabled{true};
    Milliseconds sendDelay{0};
    Milliseconds receiveDelay{0};
  };

  struct DelayedPackets {
    std::deque<std::pair<Clock::time_point, std::string>> sends;
    std::deque<std::pair<Clock::time_point, thrift::SparkHelloPacket>> receives;
  };

 public:
  /*
   * FakeNeighbor represents a single simulated Spark neighbor
   */
  struct FakeNeighbor {
    std::string nodeName; /* Name of the fake node (e.g., "spine-0") */
    std::string ifName; /* Interface name on fake node */
    int ifIndex{0}; /* Interface index for MockIoProvider */
    folly::IPAddressV6 v6Addr; /* IPv6 address of fake node */
    folly::IPAddressV4 v4Addr; /* IPv4 address of fake node */

    /* OpenR ctrl thrift port for KvStore sync (default 2018, per-neighbor) */
    uint16_t ctrlPort{2018};

    /*
     * OpenR area this neighbor belongs to. Advertised in the Spark handshake so
     * the DUT forms the adjacency in the matching area; the DUT must have area
     * config that accepts it or it silently drops the neighbor. Defaults to the
     * OpenR default area ("0") to preserve single-area behavior.
     */
    std::string area{"0"};

    /* Spark state machine */
    thrift::SparkNeighState state{thrift::SparkNeighState::IDLE};
    uint64_t seqNum{1};

    /* DUT's state (learned from DUT's packets) */
    std::string dutNodeName;
    std::optional<uint64_t> dutSeqNum;
    std::optional<int64_t> dutTimestamp;
    std::optional<int64_t> dutReceiveTimestamp;

    /* Interface on DUT that connects to this neighbor */
    std::string dutIfName;
    int dutIfIndex{0};

    /* Timing */
    std::chrono::steady_clock::time_point lastHelloTime;
    std::chrono::steady_clock::time_point lastHandshakeTime;
    std::chrono::steady_clock::time_point lastHeartbeatTime;

    /* Failure simulation - when true, neighbor stops sending packets */
    bool failed{false};

    /* True once DUT confirms adjacency (handshake with isAdjEstablished=true
     * or heartbeat received). Until then, keep fast-init hello rate so the
     * DUT can complete its side of the negotiation. */
    bool dutEstablished{false};
    PeerControls controls;
    Clock::time_point restartUntil{};
    std::optional<DelayedPackets> delayed;
  };

  /*
   * Construct SparkFaker with SparkIoInterface for packet I/O
   *
   * Use MockSparkIo for in-process testing with MockIoProvider.
   * Use RealSparkIo for testing against real DUTs over the network.
   */
  explicit SparkFaker(std::shared_ptr<SparkIoInterface> io);

  /*
   * Backward-compatible constructor that wraps MockIoProvider
   */
  explicit SparkFaker(std::shared_ptr<MockIoProvider> mockIo);

  ~SparkFaker();

  /*
   * Add a fake neighbor
   *
   * @param nodeName Name of the fake node (e.g., "spine-0")
   * @param ifName Interface name on fake node
   * @param ifIndex Interface index for MockIoProvider
   * @param v6Addr IPv6 address of fake node (link-local)
   * @param dutIfName Interface name on DUT that connects to this neighbor
   * @param dutIfIndex Interface index on DUT
   */
  void addNeighbor(
      const std::string& nodeName,
      const std::string& ifName,
      int ifIndex,
      const std::string& v6Addr,
      const std::string& dutIfName,
      int dutIfIndex,
      const std::string& v4Addr = "0.0.0.0");

  /*
   * Start sending Spark packets
   * Begins hello loop and state machine processing
   */
  void start();

  /*
   * Stop sending packets
   */
  void stop();

  /*
   * Get count of fake neighbors
   */
  size_t
  getNeighborCount() const {
    std::lock_guard<std::mutex> lock(neighborsMutex_);
    return neighbors_.size();
  }

  /*
   * Simulate neighbor failure
   * Stops sending packets from specified neighbor (DUT will timeout)
   *
   * @param nodeName Name of the neighbor to fail
   * @return true if neighbor was found and failed
   */
  bool failNeighbor(const std::string& nodeName);

  /*
   * Recover a failed neighbor
   * Resumes sending packets from specified neighbor
   *
   * @param nodeName Name of the neighbor to recover
   * @return true if neighbor was found and recovered
   */
  bool recoverNeighbor(const std::string& nodeName);

  void configurePeer(
      const std::string& nodeName, const thrift::SparkPeerControls& controls);
  void restartPeer(const std::string& nodeName, int32_t downtimeMs);

  /*
   * Get neighbor state (for testing)
   */
  std::optional<thrift::SparkNeighState> getNeighborState(
      const std::string& nodeName) const;

  /*
   * Set the ctrl thrift port for a specific neighbor.
   * This port is advertised in the Spark handshake so the DUT's KvStore
   * connects to the right FakeKvStoreHandler for this neighbor.
   *
   * @param nodeName Name of the neighbor
   * @param port Port number for the FakeKvStoreHandler
   * @return true if neighbor was found and updated
   */
  bool setNeighborCtrlPort(const std::string& nodeName, uint16_t port);

  /*
   * Set the OpenR area advertised in a specific neighbor's Spark handshake, so
   * the DUT forms that adjacency in the matching area. The DUT must have area
   * config (interface/neighbor regex) accepting this area, otherwise it
   * silently drops the neighbor.
   *
   * @param nodeName Name of the neighbor
   * @param area OpenR area name
   * @return true if neighbor was found and updated
   */
  bool setNeighborArea(const std::string& nodeName, const std::string& area);

  /*
   * Get the OpenR area for a specific neighbor (for testing/verification).
   *
   * @param nodeName Name of the neighbor
   * @return the neighbor's area, or std::nullopt if the neighbor is not found
   */
  std::optional<std::string> getNeighborArea(const std::string& nodeName) const;

  /*
   * Handle packet from DUT (for testing)
   * Normally MockIoProvider delivers packets, but this allows manual injection
   */
  void handleDutPacket(
      const std::string& ifName, const thrift::SparkHelloPacket& packet);

  /*
   * Handle raw packet from DUT via callback
   * Parses the packet and calls handleDutPacket
   */
  void handleRawDutPacket(
      const std::string& srcIfName,
      const std::string& dstIfName,
      const folly::IPAddress& srcAddr,
      const std::string& packet);

  /*
   * Register callbacks with MockIoProvider for bidirectional communication
   * Called automatically in start() after neighbors are added
   */
  void registerCallbacks();

 private:
  void handleDutPacketForNeighbor(
      FakeNeighbor& neighbor, const thrift::SparkHelloPacket& packet);
  FakeNeighbor& findPeerLocked(const std::string& nodeName);
  void discardQueuedPackets(FakeNeighbor& neighbor);
  static void resetDiscovery(FakeNeighbor& neighbor);
  static bool peerPaused(const FakeNeighbor& neighbor);
  static bool allowSend(FakeNeighbor& neighbor, PacketControl& control);
  bool queuePacket(
      FakeNeighbor& neighbor, const thrift::SparkHelloPacket& packet);
  void enqueueSend(FakeNeighbor& neighbor, std::string packet);

  /*
   * Build SparkHelloMsg for a neighbor
   */
  thrift::SparkHelloMsg buildHelloMsg(
      FakeNeighbor& neighbor, bool restarting, bool addressChange);

  /*
   * Build SparkHandshakeMsg for a neighbor
   */
  thrift::SparkHandshakeMsg buildHandshakeMsg(
      FakeNeighbor& neighbor, const std::string& dutNodeName);

  /*
   * Build SparkHeartbeatMsg for a neighbor
   */
  thrift::SparkHeartbeatMsg buildHeartbeatMsg(FakeNeighbor& neighbor);

  /*
   * Send hello packet from a fake neighbor
   */
  void sendHello(
      FakeNeighbor& neighbor,
      bool restarting = false,
      bool addressChange = false);

  /*
   * Send handshake packet from a fake neighbor
   */
  void sendHandshake(FakeNeighbor& neighbor);

  /*
   * Send heartbeat packet from a fake neighbor
   */
  void sendHeartbeat(FakeNeighbor& neighbor);

  /*
   * Main loop that sends periodic hellos and heartbeats
   */
  void runLoop();

  void flushPendingPackets();

  /*
   * Process state machine for a single neighbor
   */
  void processNeighbor(FakeNeighbor& neighbor);

  std::shared_ptr<SparkIoInterface> io_;
  mutable std::mutex neighborsMutex_;
  std::vector<FakeNeighbor> neighbors_;
  struct PendingSend {
    std::string nodeName;
    int dutIfIndex;
    folly::IPAddress srcAddr;
    std::string packet;
  };
  std::deque<PendingSend> pendingSends_;
  bool flushing_{false};
  struct ReceivedPacket {
    std::string srcIfName;
    std::string dstIfName;
    folly::IPAddress srcAddr;
    std::string packet;
  };
  std::mutex receivedPacketsMutex_;
  std::deque<ReceivedPacket> receivedPackets_;

  std::atomic<bool> running_{false};
  std::unique_ptr<std::thread> thread_;

  /* Timing parameters (matching DUT production spark_config) */
  const std::chrono::milliseconds fastInitHelloInterval_{
      500}; /* fastinit_hello_time_ms
             */
  const std::chrono::milliseconds helloInterval_{20000}; /* hello_time_s */
  const std::chrono::milliseconds heartbeatInterval_{10000}; /* hold_time_s / 3
                                                              */

  /* Serializer for thrift packets */
  apache::thrift::CompactSerializer serializer_;

 public:
  /*
   * Stats counters for observability
   */
  struct Stats {
    std::atomic<uint64_t> hellosSent{0};
    std::atomic<uint64_t> hellosReceived{0};
    std::atomic<uint64_t> handshakesSent{0};
    std::atomic<uint64_t> handshakesReceived{0};
    std::atomic<uint64_t> heartbeatsSent{0};
    std::atomic<uint64_t> heartbeatsReceived{0};
    std::atomic<uint64_t> parseErrors{0};
    std::atomic<uint64_t> neighborsEstablished{0};
  };

  /*
   * Get stats for monitoring
   */
  const Stats&
  getStats() const {
    return stats_;
  }

  /*
   * Get detailed neighbor status as formatted string
   */
  std::string getNeighborStatusReport() const;

  /*
   * Structured per-neighbor view for programmatic consumers (e.g. the Thrift
   * getNeighborStats RPC). Same data as getNeighborStatusReport(), minus the
   * formatting; state is pre-stringified via enumNameSafe.
   */
  struct NeighborView {
    std::string name;
    std::string state;
    std::string dutNodeName;
    bool failed{false};
  };
  std::vector<NeighborView> getNeighborViews() const;

  /*
   * Get summary stats as formatted string
   */
  std::string getStatsReport() const;

 private:
  Stats stats_;
};

} // namespace openr
