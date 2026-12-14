/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/SparkFaker.h>

#include <algorithm>

#include <fmt/format.h>
#include <folly/logging/xlog.h>

#include <folly/io/IOBuf.h>
#include <openr/common/Constants.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/tests/mocks/MockIoProvider.h>
#include <openr/tests/scale/MockSparkIo.h>

namespace openr {
namespace {

constexpr size_t kMaxDelayedPeerPackets = 256;

thrift::SparkPeerError
sparkPeerError(std::string message) {
  thrift::SparkPeerError error;
  error.message() = std::move(message);
  return error;
}

} // namespace

SparkFaker::SparkFaker(std::shared_ptr<SparkIoInterface> io)
    : io_(std::move(io)) {}

SparkFaker::SparkFaker(std::shared_ptr<MockIoProvider> mockIo)
    : io_(std::make_shared<MockSparkIo>(std::move(mockIo))) {}

SparkFaker::~SparkFaker() {
  stop();
}

void
SparkFaker::addNeighbor(
    const std::string& nodeName,
    const std::string& ifName,
    int ifIndex,
    const std::string& v6Addr,
    const std::string& dutIfName,
    int dutIfIndex,
    const std::string& v4Addr) {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  FakeNeighbor neighbor;
  neighbor.nodeName = nodeName;
  neighbor.ifName = ifName;
  neighbor.ifIndex = ifIndex;
  neighbor.v6Addr = folly::IPAddressV6(v6Addr);
  neighbor.v4Addr = folly::IPAddressV4(v4Addr);
  neighbor.dutIfName = dutIfName;
  neighbor.dutIfIndex = dutIfIndex;
  neighbor.state = thrift::SparkNeighState::IDLE;
  neighbor.seqNum = 1;
  neighbor.lastHelloTime = std::chrono::steady_clock::now();
  neighbor.lastHandshakeTime = std::chrono::steady_clock::now();
  neighbor.lastHeartbeatTime = std::chrono::steady_clock::now();

  neighbors_.push_back(std::move(neighbor));

  /*
   * Register the interface with the I/O layer
   */
  io_->addInterface(ifName, ifIndex);

  XLOGF(
      DBG1,
      "SparkFaker: Added neighbor {} on {} (ifIndex={}) -> DUT {}",
      nodeName,
      ifName,
      ifIndex,
      dutIfName);
}

void
SparkFaker::start() {
  if (running_.exchange(true)) {
    return; /* already running */
  }

  /*
   * Register callbacks with I/O layer to receive DUT's packets
   */
  registerCallbacks();

  /*
   * Start the I/O layer (for RealSparkIo, this starts receive threads)
   */
  io_->startReceiving();

  thread_ = std::make_unique<std::thread>([this]() { runLoop(); });

  XLOGF(DBG1, "SparkFaker: Started with {} neighbors", getNeighborCount());
}

void
SparkFaker::stop() {
  if (!running_.exchange(false)) {
    return; /* already stopped */
  }

  /*
   * Stop the I/O layer (for RealSparkIo, this stops receive threads)
   */
  io_->stopReceiving();

  if (thread_ && thread_->joinable()) {
    thread_->join();
  }
  thread_.reset();

  {
    std::lock_guard<std::mutex> lock(neighborsMutex_);
    pendingSends_.clear();
    for (auto& neighbor : neighbors_) {
      if (neighbor.delayed) {
        neighbor.delayed->sends.clear();
        neighbor.delayed->receives.clear();
      }
    }
  }
  {
    std::lock_guard<std::mutex> lock(receivedPacketsMutex_);
    receivedPackets_.clear();
  }

  XLOG(DBG1, "SparkFaker: Stopped");
}

bool
SparkFaker::failNeighbor(const std::string& nodeName) {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  for (auto& neighbor : neighbors_) {
    if (neighbor.nodeName == nodeName) {
      neighbor.failed = true;
      discardQueuedPackets(neighbor);
      XLOGF(
          DBG1,
          "SparkFaker: Failed neighbor {} - stopping packet transmission",
          nodeName);
      return true;
    }
  }
  XLOGF(DBG1, "SparkFaker: Neighbor {} not found", nodeName);
  return false;
}

bool
SparkFaker::recoverNeighbor(const std::string& nodeName) {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  for (auto& neighbor : neighbors_) {
    if (neighbor.nodeName == nodeName) {
      neighbor.failed = false;
      /*
       * Reset state to IDLE so we go through full handshake again
       */
      neighbor.state = thrift::SparkNeighState::IDLE;
      neighbor.dutSeqNum = std::nullopt;
      neighbor.dutTimestamp = std::nullopt;
      neighbor.dutReceiveTimestamp.reset();
      XLOGF(
          DBG1,
          "SparkFaker: Recovered neighbor {} - resuming packet transmission",
          nodeName);
      return true;
    }
  }
  XLOGF(DBG1, "SparkFaker: Neighbor {} not found", nodeName);
  return false;
}

SparkFaker::FakeNeighbor&
SparkFaker::findPeerLocked(const std::string& nodeName) {
  const auto found =
      std::find_if(neighbors_.begin(), neighbors_.end(), [&](const auto& peer) {
        return peer.nodeName == nodeName;
      });
  if (found == neighbors_.end()) {
    throw sparkPeerError(
        fmt::format("Unknown simulated Spark peer: {}", nodeName));
  }
  return *found;
}

void
SparkFaker::discardQueuedPackets(FakeNeighbor& neighbor) {
  if (neighbor.delayed) {
    neighbor.delayed->sends.clear();
    neighbor.delayed->receives.clear();
  }
  std::erase_if(pendingSends_, [&](const auto& pending) {
    return pending.nodeName == neighbor.nodeName;
  });
}

void
SparkFaker::resetDiscovery(FakeNeighbor& neighbor) {
  neighbor.state = thrift::SparkNeighState::IDLE;
  neighbor.dutEstablished = false;
  neighbor.dutSeqNum.reset();
  neighbor.dutTimestamp.reset();
  neighbor.dutReceiveTimestamp.reset();
  neighbor.lastHelloTime = {};
  neighbor.lastHandshakeTime = {};
  neighbor.lastHeartbeatTime = {};
}

void
SparkFaker::configurePeer(
    const std::string& nodeName, const thrift::SparkPeerControls& requested) {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  auto& peer = findPeerLocked(nodeName);
  auto controls = peer.controls;

  const auto updatePacket = [](PacketControl& packet, const auto& update) {
    if (!update.has_value()) {
      return;
    }
    packet.enabled = update->enabled().value_or(packet.enabled);
    packet.dropNext = update->dropNext().value_or(packet.dropNext);
    if (packet.dropNext < 0) {
      throw sparkPeerError("Packet drop count must be nonnegative");
    }
  };
  updatePacket(controls.hello, requested.hello());
  updatePacket(controls.handshake, requested.handshake());
  updatePacket(controls.heartbeat, requested.heartbeat());

  const auto updateTime =
      [](auto& time, const auto& update, const char* name, int minimum) {
        if (update.has_value()) {
          if (*update < minimum) {
            throw sparkPeerError(
                fmt::format("{} must be at least {} ms", name, minimum));
          }
          time = Milliseconds(*update);
        }
      };
  updateTime(controls.holdTime, requested.holdTimeMs(), "Hold time", 1);
  updateTime(
      controls.gracefulRestartTime,
      requested.gracefulRestartTimeMs(),
      "Graceful restart time",
      1);
  updateTime(
      controls.helloInterval, requested.helloIntervalMs(), "Hello interval", 1);
  updateTime(
      controls.heartbeatInterval,
      requested.heartbeatIntervalMs(),
      "Heartbeat interval",
      1);
  updateTime(controls.sendDelay, requested.sendDelayMs(), "Send delay", 0);
  updateTime(
      controls.receiveDelay, requested.receiveDelayMs(), "Receive delay", 0);

  controls.holdAdjacency =
      requested.holdAdjacency().value_or(controls.holdAdjacency);
  controls.receiveEnabled =
      requested.receiveEnabled().value_or(controls.receiveEnabled);
  try {
    if (requested.transportAddressV4().has_value()) {
      controls.transportV4.emplace(*requested.transportAddressV4());
    }
    if (requested.transportAddressV6().has_value()) {
      controls.transportV6.emplace(*requested.transportAddressV6());
    }
  } catch (const std::exception& ex) {
    throw sparkPeerError(
        fmt::format("Invalid transport address: {}", ex.what()));
  }

  const bool addressChanged = controls.transportV4.value_or(peer.v4Addr) !=
          peer.controls.transportV4.value_or(peer.v4Addr) ||
      controls.transportV6.value_or(peer.v6Addr) !=
          peer.controls.transportV6.value_or(peer.v6Addr);
  const bool delayEnabled = controls.sendDelay != Milliseconds::zero() ||
      controls.receiveDelay != Milliseconds::zero();
  if (delayEnabled && !peer.delayed) {
    peer.delayed.emplace();
  }
  discardQueuedPackets(peer);
  if (!delayEnabled) {
    peer.delayed.reset();
  }
  peer.controls = std::move(controls);
  if (addressChanged && peer.state == thrift::SparkNeighState::ESTABLISHED) {
    sendHello(peer, /*restarting=*/false, /*addressChange=*/true);
    resetDiscovery(peer);
  } else {
    peer.lastHelloTime = {};
    peer.lastHandshakeTime = {};
    peer.lastHeartbeatTime = {};
  }
}

void
SparkFaker::restartPeer(const std::string& nodeName, int32_t downtimeMs) {
  if (downtimeMs < 0) {
    throw sparkPeerError("Restart downtime must be nonnegative");
  }
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  auto& peer = findPeerLocked(nodeName);
  discardQueuedPackets(peer);
  sendHello(peer, /*restarting=*/true);
  resetDiscovery(peer);
  peer.seqNum = 1;
  peer.restartUntil = Clock::now() + Milliseconds(downtimeMs);
}

std::optional<thrift::SparkNeighState>
SparkFaker::getNeighborState(const std::string& nodeName) const {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  for (const auto& neighbor : neighbors_) {
    if (neighbor.nodeName == nodeName) {
      return neighbor.state;
    }
  }
  return std::nullopt;
}

bool
SparkFaker::setNeighborCtrlPort(const std::string& nodeName, uint16_t port) {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  for (auto& neighbor : neighbors_) {
    if (neighbor.nodeName == nodeName) {
      neighbor.ctrlPort = port;
      XLOGF(DBG1, "SparkFaker: Set ctrlPort for {} to {}", nodeName, port);
      return true;
    }
  }
  XLOGF(DBG1, "SparkFaker: Neighbor {} not found", nodeName);
  return false;
}

bool
SparkFaker::setNeighborArea(
    const std::string& nodeName, const std::string& area) {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  for (auto& neighbor : neighbors_) {
    if (neighbor.nodeName == nodeName) {
      neighbor.area = area;
      XLOGF(DBG1, "SparkFaker: Set area for {} to {}", nodeName, area);
      return true;
    }
  }
  XLOGF(DBG1, "SparkFaker: Neighbor {} not found", nodeName);
  return false;
}

std::optional<std::string>
SparkFaker::getNeighborArea(const std::string& nodeName) const {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  for (const auto& neighbor : neighbors_) {
    if (neighbor.nodeName == nodeName) {
      return neighbor.area;
    }
  }
  return std::nullopt;
}

thrift::SparkHelloMsg
SparkFaker::buildHelloMsg(
    FakeNeighbor& neighbor, bool restarting, bool addressChange) {
  thrift::SparkHelloMsg helloMsg;
  helloMsg.nodeName() = neighbor.nodeName;
  helloMsg.ifName() = neighbor.ifName;
  helloMsg.seqNum() = neighbor.seqNum++;

  /*
   * Build neighborInfos map - this proves we see the DUT
   * Only include if we've learned the DUT's info
   */
  if (neighbor.dutSeqNum.has_value()) {
    thrift::ReflectedNeighborInfo neighborInfo;
    neighborInfo.seqNum() = neighbor.dutSeqNum.value();
    neighborInfo.lastNbrMsgSentTsInUs() = neighbor.dutTimestamp.value_or(0);
    neighborInfo.lastMyMsgRcvdTsInUs() =
        neighbor.dutReceiveTimestamp.value_or(0);
    helloMsg.neighborInfos()[neighbor.dutNodeName] = neighborInfo;
  }

  /*
   * Version info - just the version number (i32)
   */
  helloMsg.version() = Constants::kOpenrVersion;

  /*
   * Solicit response in IDLE/WARM states for faster discovery
   */
  helloMsg.solicitResponse() =
      (neighbor.state == thrift::SparkNeighState::IDLE ||
       neighbor.state == thrift::SparkNeighState::WARM);

  helloMsg.restarting() = restarting;
  if (addressChange) {
    helloMsg.addressChange() = true;
  }
  helloMsg.sentTsInUs() =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();

  return helloMsg;
}

thrift::SparkHandshakeMsg
SparkFaker::buildHandshakeMsg(
    FakeNeighbor& neighbor, const std::string& dutNodeName) {
  thrift::SparkHandshakeMsg handshakeMsg;
  handshakeMsg.nodeName() = neighbor.nodeName;
  handshakeMsg.isAdjEstablished() =
      (neighbor.state == thrift::SparkNeighState::ESTABLISHED);
  handshakeMsg.holdTime() = neighbor.controls.holdTime.count();
  handshakeMsg.gracefulRestartTime() =
      neighbor.controls.gracefulRestartTime.count();
  handshakeMsg.transportAddressV6() =
      toBinaryAddress(neighbor.controls.transportV6.value_or(neighbor.v6Addr));
  handshakeMsg.transportAddressV4() =
      toBinaryAddress(neighbor.controls.transportV4.value_or(neighbor.v4Addr));
  handshakeMsg.openrCtrlThriftPort() = neighbor.ctrlPort;
  handshakeMsg.area() = neighbor.area;
  handshakeMsg.neighborNodeName() = dutNodeName;

  return handshakeMsg;
}

thrift::SparkHeartbeatMsg
SparkFaker::buildHeartbeatMsg(FakeNeighbor& neighbor) {
  thrift::SparkHeartbeatMsg heartbeatMsg;
  heartbeatMsg.nodeName() = neighbor.nodeName;
  heartbeatMsg.seqNum() = neighbor.seqNum++;
  heartbeatMsg.holdAdjacency() = neighbor.controls.holdAdjacency;

  return heartbeatMsg;
}

bool
SparkFaker::peerPaused(const FakeNeighbor& neighbor) {
  return neighbor.failed || Clock::now() < neighbor.restartUntil;
}

bool
SparkFaker::allowSend(FakeNeighbor& neighbor, PacketControl& control) {
  if (peerPaused(neighbor) || !control.enabled) {
    return false;
  }
  if (control.dropNext > 0) {
    --control.dropNext;
    return false;
  }
  return true;
}

void
SparkFaker::enqueueSend(FakeNeighbor& neighbor, std::string packet) {
  pendingSends_.push_back(
      {neighbor.nodeName,
       neighbor.dutIfIndex,
       folly::IPAddress(neighbor.v6Addr),
       std::move(packet)});
}

bool
SparkFaker::queuePacket(
    FakeNeighbor& neighbor, const thrift::SparkHelloPacket& packet) {
  const auto delay = neighbor.controls.sendDelay;
  if (delay != Milliseconds::zero() &&
      neighbor.delayed->sends.size() >= kMaxDelayedPeerPackets) {
    return false;
  }
  auto serialized = writeThriftObjStr(packet, serializer_);
  if (delay == Milliseconds::zero()) {
    enqueueSend(neighbor, std::move(serialized));
  } else {
    neighbor.delayed->sends.emplace_back(
        Clock::now() + delay, std::move(serialized));
  }
  return true;
}

void
SparkFaker::sendHello(
    FakeNeighbor& neighbor, bool restarting, bool addressChange) {
  neighbor.lastHelloTime = Clock::now();
  if (!allowSend(neighbor, neighbor.controls.hello)) {
    return;
  }
  auto helloMsg = buildHelloMsg(neighbor, restarting, addressChange);

  thrift::SparkHelloPacket pkt;
  pkt.helloMsg() = std::move(helloMsg);

  if (!queuePacket(neighbor, pkt)) {
    return;
  }

  stats_.hellosSent++;

  if (XLOG_IS_ON(DBG3)) {
    XLOGF(
        DBG3,
        "[SPARK-FAKER] HELLO SENT: {} -> DUT:{} state={} seqNum={}",
        neighbor.nodeName,
        neighbor.dutIfName,
        apache::thrift::util::enumNameSafe(neighbor.state),
        neighbor.seqNum - 1);
  }
}

void
SparkFaker::sendHandshake(FakeNeighbor& neighbor) {
  if (neighbor.dutNodeName.empty()) {
    XLOG(DBG2, "SparkFaker: Cannot send handshake, DUT node name unknown");
    return;
  }

  neighbor.lastHandshakeTime = Clock::now();
  if (!allowSend(neighbor, neighbor.controls.handshake)) {
    return;
  }
  auto handshakeMsg = buildHandshakeMsg(neighbor, neighbor.dutNodeName);

  thrift::SparkHelloPacket pkt;
  pkt.handshakeMsg() = std::move(handshakeMsg);

  if (!queuePacket(neighbor, pkt)) {
    return;
  }

  stats_.handshakesSent++;

  if (XLOG_IS_ON(DBG2)) {
    XLOGF(
        DBG2,
        "[SPARK-FAKER] HANDSHAKE SENT: {} -> DUT:{} isAdjEstablished={}",
        neighbor.nodeName,
        neighbor.dutNodeName,
        (neighbor.state == thrift::SparkNeighState::ESTABLISHED));
  }
}

void
SparkFaker::sendHeartbeat(FakeNeighbor& neighbor) {
  neighbor.lastHeartbeatTime = Clock::now();
  if (!allowSend(neighbor, neighbor.controls.heartbeat)) {
    return;
  }
  auto heartbeatMsg = buildHeartbeatMsg(neighbor);

  thrift::SparkHelloPacket pkt;
  pkt.heartbeatMsg() = std::move(heartbeatMsg);

  if (!queuePacket(neighbor, pkt)) {
    return;
  }

  stats_.heartbeatsSent++;

  if (XLOG_IS_ON(DBG3)) {
    XLOGF(
        DBG3,
        "[SPARK-FAKER] HEARTBEAT SENT: {} seqNum={}",
        neighbor.nodeName,
        neighbor.seqNum - 1);
  }
}

void
SparkFaker::flushPendingPackets() {
  {
    std::lock_guard<std::mutex> lock(neighborsMutex_);
    if (flushing_) {
      return;
    }
    flushing_ = true;
  }

  try {
    while (true) {
      std::optional<PendingSend> pending;
      {
        std::lock_guard<std::mutex> lock(neighborsMutex_);
        if (pendingSends_.empty()) {
          flushing_ = false;
          return;
        }
        pending.emplace(std::move(pendingSends_.front()));
        pendingSends_.pop_front();
      }
      io_->sendPacket(
          pending->dutIfIndex,
          pending->srcAddr,
          pending->packet,
          std::chrono::milliseconds(0));
    }
  } catch (...) {
    std::lock_guard<std::mutex> lock(neighborsMutex_);
    flushing_ = false;
    throw;
  }
}

void
SparkFaker::handleDutPacket(
    const std::string& ifName, const thrift::SparkHelloPacket& packet) {
  {
    std::lock_guard<std::mutex> lock(neighborsMutex_);
    /*
     * Dispatch to ALL neighbors whose ifName matches.
     * For MockSparkIo: each neighbor has a unique ifName, so this finds one.
     * For RealSparkIo: the receive loop calls each neighbor's callback
     * separately, so ifName matches one specific neighbor per call.
     */
    bool found = false;
    for (auto& n : neighbors_) {
      if (n.ifName != ifName) {
        continue;
      }
      found = true;
      if (peerPaused(n) || !n.controls.receiveEnabled) {
        continue;
      }
      const auto delay = n.controls.receiveDelay;
      if (delay == Milliseconds::zero()) {
        handleDutPacketForNeighbor(n, packet);
      } else if (n.delayed->receives.size() < kMaxDelayedPeerPackets) {
        n.delayed->receives.emplace_back(Clock::now() + delay, packet);
      }
    }

    if (!found) {
      if (XLOG_IS_ON(DBG2)) {
        XLOGF(
            DBG2,
            "[SPARK-FAKER] WARN: Received packet on unknown interface {}",
            ifName);
      }
    }
  }
  flushPendingPackets();
}

void
SparkFaker::handleDutPacketForNeighbor(
    FakeNeighbor& neighbor, const thrift::SparkHelloPacket& packet) {
  /*
   * Process hello message from DUT
   */
  if (packet.helloMsg().has_value()) {
    const auto& hello = packet.helloMsg().value();

    /*
     * Filter self-packets: if the hello's nodeName matches our own name,
     * this is our own multicast being looped back. Drop it.
     */
    if (*hello.nodeName() == neighbor.nodeName) {
      XLOGF(
          DBG3, "[SPARK-FAKER] Dropping self-hello for {}", neighbor.nodeName);
      return;
    }

    neighbor.dutNodeName = *hello.nodeName();
    neighbor.dutSeqNum = *hello.seqNum();
    neighbor.dutTimestamp = *hello.sentTsInUs();
    neighbor.dutReceiveTimestamp =
        std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch())
            .count();
    stats_.hellosReceived++;

    if (XLOG_IS_ON(DBG2)) {
      XLOGF(
          DBG2,
          "[SPARK-FAKER] HELLO RECV: DUT:{} -> {} seqNum={} state={}",
          neighbor.dutNodeName,
          neighbor.nodeName,
          neighbor.dutSeqNum.value(),
          apache::thrift::util::enumNameSafe(neighbor.state));
    }

    /*
     * State machine transition based on hello content
     */
    if (neighbor.state == thrift::SparkNeighState::IDLE) {
      neighbor.state = thrift::SparkNeighState::WARM;
      XLOGF(
          INFO,
          "[SPARK-FAKER] STATE: {} IDLE -> WARM (discovered DUT:{})",
          neighbor.nodeName,
          neighbor.dutNodeName);
    }

    /*
     * Check if DUT sees us (our nodeName in their neighborInfos)
     */
    auto it = hello.neighborInfos()->find(neighbor.nodeName);
    if (it != hello.neighborInfos()->end()) {
      if (neighbor.state == thrift::SparkNeighState::WARM) {
        neighbor.state = thrift::SparkNeighState::NEGOTIATE;
        XLOGF(
            INFO,
            "[SPARK-FAKER] STATE: {} WARM -> NEGOTIATE (DUT sees us)",
            neighbor.nodeName);
        sendHandshake(neighbor);
      }
    }
  }

  /*
   * Process handshake message from DUT
   */
  if (packet.handshakeMsg().has_value()) {
    const auto& handshake = packet.handshakeMsg().value();

    /*
     * Filter self-packets: if the handshake's nodeName matches our own,
     * this is our own multicast being looped back. Drop it.
     */
    if (*handshake.nodeName() == neighbor.nodeName) {
      XLOGF(
          DBG3,
          "[SPARK-FAKER] Dropping self-handshake for {}",
          neighbor.nodeName);
      return;
    }

    stats_.handshakesReceived++;

    if (XLOG_IS_ON(DBG2)) {
      XLOGF(
          DBG2,
          "[SPARK-FAKER] HANDSHAKE RECV: DUT:{} -> {} neighborNodeName={}",
          *handshake.nodeName(),
          neighbor.nodeName,
          handshake.neighborNodeName().value_or("none"));
    }

    /*
     * Check if handshake is for us
     */
    if (handshake.neighborNodeName().has_value() &&
        handshake.neighborNodeName().value() == neighbor.nodeName) {
      if (neighbor.state == thrift::SparkNeighState::NEGOTIATE) {
        /*
         * Transition to ESTABLISHED. Matches the real Spark FSM which
         * only allows NEGOTIATE + HANDSHAKE_RCVD -> ESTABLISHED.
         * The WARM -> NEGOTIATE transition happens via hello (seeing
         * ourselves in DUT's neighborInfos), driven by fast-init
         * hello rate (500ms) so convergence is fast.
         */
        neighbor.state = thrift::SparkNeighState::ESTABLISHED;
        stats_.neighborsEstablished++;
        XLOGF(
            INFO,
            "[SPARK-FAKER] STATE: {} NEGOTIATE -> ESTABLISHED (adjacency up!)",
            neighbor.nodeName);
        sendHandshake(neighbor);
      } else if (
          neighbor.state == thrift::SparkNeighState::ESTABLISHED &&
          !*handshake.isAdjEstablished()) {
        /*
         * DUT is still negotiating. Reply with isAdjEstablished=true
         * so DUT can complete its transition. Matches real Spark behavior
         * (processHandshakeMsg responds to !isAdjEstablished regardless
         * of local state).
         */
        sendHandshake(neighbor);
      } else if (
          neighbor.state == thrift::SparkNeighState::ESTABLISHED &&
          *handshake.isAdjEstablished() && !neighbor.dutEstablished) {
        /*
         * DUT confirms adjacency is established on its side too.
         * Now we can switch to steady-state hello rate.
         */
        neighbor.dutEstablished = true;
        XLOGF(
            INFO,
            "[SPARK-FAKER] DUT confirmed ESTABLISHED for {}",
            neighbor.nodeName);
      }
    }
  }

  /*
   * Process heartbeat - just keep track
   */
  if (packet.heartbeatMsg().has_value()) {
    stats_.heartbeatsReceived++;

    /*
     * Heartbeats only come from ESTABLISHED neighbors, so this
     * confirms the DUT is established on its side.
     */
    if (!neighbor.dutEstablished) {
      neighbor.dutEstablished = true;
      XLOGF(
          INFO,
          "[SPARK-FAKER] DUT confirmed ESTABLISHED for {} (via heartbeat)",
          neighbor.nodeName);
    }

    if (XLOG_IS_ON(DBG3)) {
      XLOGF(DBG3, "[SPARK-FAKER] HEARTBEAT RECV: DUT -> {}", neighbor.nodeName);
    }
  }
}

void
SparkFaker::processNeighbor(FakeNeighbor& neighbor) {
  const auto now = Clock::now();
  if (neighbor.delayed) {
    auto& sends = neighbor.delayed->sends;
    while (!sends.empty() && sends.front().first <= now) {
      enqueueSend(neighbor, std::move(sends.front().second));
      sends.pop_front();
    }
  }
  if (peerPaused(neighbor)) {
    return;
  }

  if (neighbor.delayed) {
    auto& receives = neighbor.delayed->receives;
    while (!receives.empty() && receives.front().first <= now) {
      handleDutPacketForNeighbor(neighbor, receives.front().second);
      receives.pop_front();
    }
  }
  const auto fastHello =
      neighbor.controls.helloInterval.value_or(fastInitHelloInterval_);
  const auto steadyHello =
      neighbor.controls.helloInterval.value_or(helloInterval_);
  const auto heartbeat = neighbor.controls.heartbeatInterval.value_or(
      std::clamp(
          neighbor.controls.holdTime / 3, Milliseconds(1), heartbeatInterval_));

  switch (neighbor.state) {
  case thrift::SparkNeighState::IDLE:
  case thrift::SparkNeighState::WARM: {
    /*
     * Send hello at fast-init rate for rapid discovery
     */
    if (now - neighbor.lastHelloTime >= fastHello) {
      sendHello(neighbor);
    }
    break;
  }

  case thrift::SparkNeighState::NEGOTIATE: {
    /*
     * Send hello and handshake on SEPARATE timers to avoid burst
     * rate limiting on the DUT. Real Spark uses independent timers
     * for hello and handshake sends.
     */
    if (now - neighbor.lastHelloTime >= fastHello) {
      sendHello(neighbor);
    }
    if (now - neighbor.lastHandshakeTime >= fastHello) {
      sendHandshake(neighbor);
    }
    break;
  }

  case thrift::SparkNeighState::ESTABLISHED: {
    /*
     * Use fast-init hello rate until DUT confirms ESTABLISHED.
     * This ensures the DUT can complete its negotiation even if
     * the first handshake exchange was lost. Once the DUT confirms
     * (via handshake with isAdjEstablished=true or heartbeat),
     * switch to steady-state 20s hello rate.
     */
    auto helloRate = neighbor.dutEstablished ? steadyHello : fastHello;
    if (now - neighbor.lastHelloTime >= helloRate) {
      sendHello(neighbor);
    }
    if (now - neighbor.lastHeartbeatTime >= heartbeat) {
      sendHeartbeat(neighbor);
    }
    break;
  }

  case thrift::SparkNeighState::RESTART:
    /*
     * RESTART state - treat like IDLE, send hellos to re-establish
     */
    if (now - neighbor.lastHelloTime >= steadyHello) {
      sendHello(neighbor);
    }
    break;

  default:
    break;
  }
}

void
SparkFaker::runLoop() {
  XLOG(DBG1, "SparkFaker: runLoop started");

  while (running_.load()) {
    std::deque<ReceivedPacket> packets;
    {
      std::lock_guard<std::mutex> lock(receivedPacketsMutex_);
      packets.swap(receivedPackets_);
    }
    for (const auto& packet : packets) {
      handleRawDutPacket(
          packet.srcIfName, packet.dstIfName, packet.srcAddr, packet.packet);
    }

    /*
     * Process each fake neighbor
     */
    {
      std::lock_guard<std::mutex> lock(neighborsMutex_);
      for (auto& neighbor : neighbors_) {
        processNeighbor(neighbor);
      }
    }
    flushPendingPackets();

    /*
     * Sleep briefly to avoid busy-spinning
     */
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }

  XLOG(DBG1, "SparkFaker: runLoop stopped");
}

void
SparkFaker::registerCallbacks() {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  /*
   * For each neighbor, register a callback to receive packets sent
   * from DUT to that neighbor's interface.
   */
  for (const auto& neighbor : neighbors_) {
    io_->registerCallback(
        neighbor.ifName,
        [this](
            const std::string& srcIfName,
            const std::string& dstIfName,
            const folly::IPAddress& srcAddr,
            const std::string& packet) {
          std::lock_guard<std::mutex> lock(receivedPacketsMutex_);
          receivedPackets_.push_back({srcIfName, dstIfName, srcAddr, packet});
        });
    XLOGF(DBG2, "SparkFaker: Registered callback for {}", neighbor.ifName);
  }
}

void
SparkFaker::handleRawDutPacket(
    const std::string& srcIfName,
    const std::string& dstIfName,
    const folly::IPAddress& /* srcAddr */,
    const std::string& packet) {
  /*
   * Parse the raw packet as SparkHelloPacket
   */
  try {
    auto ioBuf = folly::IOBuf::wrapBuffer(packet.data(), packet.size());
    apache::thrift::CompactSerializer serializer;
    auto pkt = readThriftObj<thrift::SparkHelloPacket>(*ioBuf, serializer);

    /*
     * Use dstIfName (the real interface we received on) for dispatch,
     * not srcIfName (which is "dut" / unknown for RealSparkIo).
     */
    handleDutPacket(dstIfName, pkt);

    if (XLOG_IS_ON(DBG3)) {
      XLOGF(
          DBG3,
          "[SPARK-FAKER] Processed packet from {} to {}",
          srcIfName,
          dstIfName);
    }
  } catch (const std::exception& e) {
    stats_.parseErrors++;
    if (XLOG_IS_ON(DBG2)) {
      XLOGF(
          DBG2,
          "[SPARK-FAKER] ERROR: Failed to parse packet from {}: {}",
          srcIfName,
          e.what());
    }
  }
}

std::string
SparkFaker::getNeighborStatusReport() const {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  std::string report = "\n=== SparkFaker Neighbor Status ===\n";
  report += fmt::format(
      "{:<20} {:<15} {:<20} {:<10}\n",
      "Neighbor",
      "State",
      "DUT Node",
      "Failed");
  report += std::string(65, '-') + "\n";

  for (const auto& neighbor : neighbors_) {
    report += fmt::format(
        "{:<20} {:<15} {:<20} {:<10}\n",
        neighbor.nodeName,
        apache::thrift::util::enumNameSafe(neighbor.state),
        neighbor.dutNodeName.empty() ? "(unknown)" : neighbor.dutNodeName,
        neighbor.failed ? "YES" : "no");
  }
  return report;
}

std::vector<SparkFaker::NeighborView>
SparkFaker::getNeighborViews() const {
  std::lock_guard<std::mutex> lock(neighborsMutex_);
  std::vector<NeighborView> out;
  out.reserve(neighbors_.size());
  for (const auto& neighbor : neighbors_) {
    out.push_back(
        NeighborView{
            neighbor.nodeName,
            std::string(apache::thrift::util::enumNameSafe(neighbor.state)),
            neighbor.dutNodeName,
            neighbor.failed});
  }
  return out;
}

std::string
SparkFaker::getStatsReport() const {
  return fmt::format(
      "\n=== SparkFaker Stats ===\n"
      "Hellos:      sent={:<8} recv={}\n"
      "Handshakes:  sent={:<8} recv={}\n"
      "Heartbeats:  sent={:<8} recv={}\n"
      "Parse errors: {}\n"
      "Neighbors established: {} / {}\n",
      stats_.hellosSent.load(),
      stats_.hellosReceived.load(),
      stats_.handshakesSent.load(),
      stats_.handshakesReceived.load(),
      stats_.heartbeatsSent.load(),
      stats_.heartbeatsReceived.load(),
      stats_.parseErrors.load(),
      stats_.neighborsEstablished.load(),
      getNeighborCount());
}

} // namespace openr
