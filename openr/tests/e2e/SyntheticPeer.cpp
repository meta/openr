/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/SyntheticPeer.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <map>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/SocketAddress.h>
#include <folly/io/async/AsyncServerSocket.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/tests/mocks/MockIoProvider.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>
#include <openr/tests/scale/MockSparkIo.h>
#include <openr/tests/scale/SparkFaker.h>

namespace openr::e2e {
namespace {

constexpr char kLoopback[] = "::1";
constexpr uint32_t kRpcTimeoutMs{5000};

class E2eSparkIo final : public MockSparkIo {
 public:
  using IngressObserver =
      std::function<void(const folly::IPAddress&, const std::string&)>;

  E2eSparkIo(
      std::shared_ptr<MockIoProvider> ioProvider,
      std::string transportIfName,
      SparkEgressPacer paceSpark,
      IngressObserver observeSpark)
      : MockSparkIo(std::move(ioProvider)),
        transportIfName_{std::move(transportIfName)},
        paceSpark_{std::move(paceSpark)},
        observeSpark_{std::move(observeSpark)} {}

  void
  registerCallback(
      const std::string& ifName, PacketCallback callback) override {
    MockSparkIo::registerCallback(
        transportIfName_,
        [ifName, callback = std::move(callback), observe = observeSpark_](
            const std::string& srcIfName,
            const std::string&,
            const folly::IPAddress& srcAddr,
            const std::string& packet) {
          if (observe) {
            observe(srcAddr, packet);
          }
          callback(srcIfName, ifName, srcAddr, packet);
        });
  }

  void
  addInterface(const std::string&, int ifIndex) override {
    MockSparkIo::addInterface(transportIfName_, ifIndex);
  }

  void
  beginGracefulRestart() {
    auto expected = Transmission::RUNNING;
    if (!transmission_.compare_exchange_strong(expected, Transmission::ARMED)) {
      throw std::logic_error("Synthetic peer is already restarting");
    }
  }

  bool
  isPausedForRestart() const {
    return transmission_.load() == Transmission::PAUSED;
  }

  void
  resumeSpark() {
    transmission_.store(Transmission::RESUMING);
  }

  void
  setHoldAdjacency(bool hold) {
    holdAdjacency_.store(hold);
  }

  void
  sendPacket(
      int dstIfIndex,
      const folly::IPAddress& srcAddr,
      const std::string& packet,
      std::chrono::milliseconds latency) override {
    const auto state = transmission_.load();
    if (state == Transmission::PAUSED) {
      return;
    }
    const bool holdAdjacency = holdAdjacency_.load();
    if (state == Transmission::RUNNING && !sequenceBase_ && !holdAdjacency &&
        !paceSpark_) {
      MockSparkIo::sendPacket(dstIfIndex, srcAddr, packet, latency);
      return;
    }
    apache::thrift::CompactSerializer serializer;
    if (state == Transmission::RESUMING && resumeHello_) {
      /* Send the restart-completion Hello before any new handshake. */
      MockSparkIo::sendPacket(
          dstIfIndex,
          srcAddr,
          writeThriftObjStr(*resumeHello_, serializer),
          latency);
      resumeHello_.reset();
    }
    auto message =
        readThriftObjStr<thrift::SparkHelloPacket>(packet, serializer);
    if (paceSpark_ && !paceSpark_(message)) {
      return;
    }
    if (auto hello = message.helloMsg()) {
      auto& payload = hello.value();
      payload.seqNum() = senderSequence(*payload.seqNum(), state);
      if (state == Transmission::ARMED) {
        /* Keep the valid neighbor reflection for the first resumed Hello. */
        resumeHello_ = message;
        resumeHello_->helloMsg()->seqNum() = 1;
        resumeHello_->helloMsg()->restarting() = false;
        payload.restarting() = true;
        transmission_.store(Transmission::PAUSED);
      }
    } else if (auto heartbeat = message.heartbeatMsg()) {
      auto& payload = heartbeat.value();
      payload.seqNum() = senderSequence(*payload.seqNum(), state);
      payload.holdAdjacency() = holdAdjacency;
    } else if (!paceSpark_) {
      MockSparkIo::sendPacket(dstIfIndex, srcAddr, packet, latency);
      return;
    }
    MockSparkIo::sendPacket(
        dstIfIndex, srcAddr, writeThriftObjStr(message, serializer), latency);
  }

 private:
  enum class Transmission { RUNNING, ARMED, PAUSED, RESUMING };
  int64_t
  senderSequence(int64_t sequence, Transmission state) {
    if (state == Transmission::RESUMING) {
      sequenceBase_ = sequence - 1;
      transmission_.store(Transmission::RUNNING);
    }
    /* Model the sequence reset of a new Spark sender incarnation. */
    return sequenceBase_ ? sequence - *sequenceBase_ + 1 : sequence;
  }

  std::string transportIfName_;
  SparkEgressPacer paceSpark_;
  IngressObserver observeSpark_;
  std::atomic<Transmission> transmission_{Transmission::RUNNING};
  std::atomic<bool> holdAdjacency_{false};
  // SparkFaker serializes outbound sends.
  std::optional<int64_t> sequenceBase_;
  std::optional<thrift::SparkHelloPacket> resumeHello_;
};

SyntheticPeerConfig
validate(SyntheticPeerConfig config) {
  if (config.nodeName.empty() || config.peerName.empty() ||
      config.nodeName == config.peerName || config.dutIfName.empty() ||
      config.peerIfName.empty() || config.dutIfIndex <= 0 ||
      config.peerIfIndex <= 0 || config.dutV6Address.empty() ||
      config.peerV6Address.empty() || config.dutKvStorePort == 0 ||
      !config.ioProvider || config.area.empty()) {
    throw std::invalid_argument(
        "Synthetic peer needs a real node, link, and KvStore port");
  }
  return config;
}

thrift::KeyVals
makeInitialKeys(const SyntheticPeerConfig& config) {
  const auto adjacency = createThriftAdjacency(
      config.nodeName,
      config.peerIfName,
      config.dutV6Address,
      "0.0.0.0",
      /*metric=*/1,
      /*adjLabel=*/10000 + config.peerIfIndex,
      /*isOverloaded=*/false,
      /*rtt=*/0,
      /*timestamp=*/0,
      /*weight=*/1,
      config.dutIfName);
  auto database = createAdjDb(
      config.peerName,
      {adjacency},
      /*nodeLabel=*/50000 + config.peerIfIndex,
      /*overLoadBit=*/false,
      config.area);
  apache::thrift::CompactSerializer serializer;
  thrift::KeyVals keys;
  keys.emplace(
      "adj:" + config.peerName,
      createThriftValue(
          /*version=*/1,
          config.peerName,
          writeThriftObjStr(database, serializer)));
  return keys;
}

} // namespace

class SyntheticPeer::Impl final {
 public:
  explicit Impl(SyntheticPeerConfig config)
      : config_{validate(std::move(config))},
        handler_{
            config_.kvStoreHandler
                ? std::move(config_.kvStoreHandler)
                : std::make_shared<FakeKvStoreHandler>(
                      config_.peerName,
                      config_.initialKeyVals
                          ? std::move(*config_.initialKeyVals)
                          : makeInitialKeys(config_),
                      config_.area)},
        sparkIo_{std::make_shared<E2eSparkIo>(
            config_.ioProvider,
            config_.transportIfName.empty() ? config_.peerIfName
                                            : config_.transportIfName,
            std::move(config_.paceSpark),
            std::move(config_.observeSpark))},
        sparkFaker_{sparkIo_} {
    kvStoreSocket_ =
        folly::AsyncServerSocket::UniquePtr{new folly::AsyncServerSocket()};
    kvStoreSocket_->setEnableReuseAddr(false);
    kvStoreSocket_->bind(
        std::vector<folly::IPAddress>{folly::IPAddress{kLoopback}}, 0);
    folly::SocketAddress address;
    kvStoreSocket_->getAddress(&address);
    kvStorePort_ = address.getPort();
    sparkFaker_.addNeighbor(
        config_.peerName,
        config_.peerIfName,
        config_.peerIfIndex,
        config_.peerV6Address,
        config_.dutIfName,
        config_.dutIfIndex);
    if (!sparkFaker_.setNeighborArea(config_.peerName, config_.area) ||
        !sparkFaker_.setNeighborCtrlPort(config_.peerName, kvStorePort_)) {
      throw std::logic_error("Spark peer was not registered");
    }
  }
  ~Impl() {
    stop();
  }

  void
  start() {
    if (started_ || stopped_) {
      throw std::logic_error("Synthetic peer cannot be restarted");
    }
    try {
      kvStoreServer_ = std::make_shared<apache::thrift::ThriftServer>();
      kvStoreServer_->setInterface(handler_);
      kvStoreServer_->setQueueTimeout(std::chrono::milliseconds::zero());
      kvStoreServer_->useExistingSocket(std::move(kvStoreSocket_));
      kvStoreThread_ =
          std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
              kvStoreServer_);
      sparkFaker_.start();
      started_ = true;
    } catch (...) {
      stop();
      throw;
    }
  }

  void
  stopSpark() {
    sparkFaker_.stop();
  }

  void
  beginGracefulRestart() {
    if (!started_ || stopped_) {
      throw std::logic_error("Synthetic peer is not running");
    }
    sparkIo_->beginGracefulRestart();
  }

  void
  resumeSpark() {
    if (!started_ || stopped_ || !sparkIo_->isPausedForRestart()) {
      throw std::logic_error("Synthetic peer has not announced its restart");
    }
    if (!sparkFaker_.recoverNeighbor(config_.peerName)) {
      throw std::logic_error("Synthetic Spark neighbor was not registered");
    }
    sparkIo_->resumeSpark();
  }

  void
  setHoldAdjacency(bool hold) {
    sparkIo_->setHoldAdjacency(hold);
  }

  void
  setOperational(bool operational) {
    if (!(operational ? sparkFaker_.recoverNeighbor(config_.peerName)
                      : sparkFaker_.failNeighbor(config_.peerName))) {
      throw std::logic_error("Synthetic Spark neighbor was not registered");
    }
  }

  void
  stop() {
    if (stopped_) {
      return;
    }
    stopped_ = true;
    stopSpark();
    kvStoreThread_.reset();
    kvStoreServer_.reset();
  }

  void
  publishKeyVals(const std::string& area, thrift::KeyVals keyVals) {
    if (!started_ || stopped_) {
      throw std::logic_error("Synthetic peer is not running");
    }
    if (area != config_.area) {
      throw std::invalid_argument(
          "Synthetic peer has no KvStore in area " + area);
    }
    for (const auto& [key, value] : keyVals) {
      handler_->updateKey(key, value);
    }
    thrift::KeySetParams params;
    params.keyVals() = std::move(keyVals);
    params.nodeIds() = std::vector<std::string>{config_.peerName};
    params.senderId() = config_.peerName;

    for (int attempt = 0; attempt < 3; ++attempt) {
      folly::EventBase eventBase;
      auto socket = folly::AsyncSocket::newSocket(
          &eventBase, kLoopback, config_.dutKvStorePort, kRpcTimeoutMs);
      auto channel =
          apache::thrift::RocketClientChannel::newChannel(std::move(socket));
      channel->setTimeout(kRpcTimeoutMs);
      apache::thrift::Client<thrift::KvStoreService> client{std::move(channel)};
      try {
        client.sync_setKvStoreKeyVals(params, area);
        return;
      } catch (const apache::thrift::transport::TTransportException& ex) {
        if (attempt == 2 ||
            (ex.getType() !=
                 apache::thrift::transport::TTransportException::TIMED_OUT &&
             ex.getErrno() != ECONNRESET)) {
          throw;
        }
      }
    }
  }

  void
  publishPrefix(const std::string& cidr, bool withdraw) {
    const auto prefix = folly::IPAddress::createNetwork(cidr);
    const auto prefixText = folly::IPAddress::networkToString(prefix);
    const auto found = prefixVersions_.find(prefixText);
    if (withdraw && found == prefixVersions_.end()) {
      throw std::invalid_argument("Cannot withdraw an unadvertised prefix");
    }
    const auto version = ++prefixVersions_[prefixText];
    const auto entry = createPrefixEntry(toIpPrefix(prefix));
    auto [key, value] = createPrefixKeyValue(
        config_.peerName, version, entry, config_.area, withdraw);
    publishKeyVals(config_.area, {{std::move(key), std::move(value)}});
  }

  bool
  receivedPrefix(
      const std::string& nodeName,
      const folly::CIDRNetwork& prefix,
      bool isAdvertised) const {
    const auto key = PrefixKey(nodeName, prefix, config_.area).getPrefixKeyV2();
    const auto keys = handler_->getKvStore();
    const auto it = keys.find(key);
    if (it == keys.end() || !it->second.value().has_value()) {
      return false;
    }

    apache::thrift::CompactSerializer serializer;
    const auto database = readThriftObjStr<thrift::PrefixDatabase>(
        *it->second.value(), serializer);
    return *database.thisNodeName() == nodeName &&
        database.prefixEntries()->size() == 1 &&
        toIPNetwork(*database.prefixEntries()->front().prefix()) == prefix &&
        *database.deletePrefix() != isAdvertised;
  }

  SyntheticPeerConfig config_;
  const std::shared_ptr<FakeKvStoreHandler> handler_;
  const std::shared_ptr<E2eSparkIo> sparkIo_;
  SparkFaker sparkFaker_;
  folly::AsyncServerSocket::UniquePtr kvStoreSocket_;
  uint16_t kvStorePort_{0};
  std::shared_ptr<apache::thrift::ThriftServer> kvStoreServer_;
  std::unique_ptr<apache::thrift::ScopedServerInterfaceThread> kvStoreThread_;
  std::map<std::string, int64_t> prefixVersions_;
  bool started_{false};
  bool stopped_{false};
};

SyntheticPeer::SyntheticPeer(SyntheticPeerConfig config)
    : impl_{std::make_unique<Impl>(std::move(config))} {}

SyntheticPeer::~SyntheticPeer() = default;

void
SyntheticPeer::start() {
  impl_->start();
}

void
SyntheticPeer::stopSpark() {
  impl_->stopSpark();
}

void
SyntheticPeer::stop() {
  impl_->stop();
}

void
SyntheticPeer::beginGracefulRestart() {
  impl_->beginGracefulRestart();
}

void
SyntheticPeer::resumeSpark() {
  impl_->resumeSpark();
}

void
SyntheticPeer::setHoldAdjacency(bool hold) {
  impl_->setHoldAdjacency(hold);
}

void
SyntheticPeer::setOperational(bool operational) {
  impl_->setOperational(operational);
}

void
SyntheticPeer::advertisePrefix(const std::string& cidr) {
  impl_->publishPrefix(cidr, false);
}

void
SyntheticPeer::withdrawPrefix(const std::string& cidr) {
  impl_->publishPrefix(cidr, true);
}

void
SyntheticPeer::publishKeyVals(
    const std::string& area, thrift::KeyVals keyVals) {
  impl_->publishKeyVals(area, std::move(keyVals));
}

bool
SyntheticPeer::receivedPrefix(
    const std::string& nodeName,
    const folly::CIDRNetwork& prefix,
    bool isAdvertised) const {
  return impl_->receivedPrefix(nodeName, prefix, isAdvertised);
}

const std::string&
SyntheticPeer::dutIfName() const {
  return impl_->config_.dutIfName;
}

const std::string&
SyntheticPeer::peerV6Address() const {
  return impl_->config_.peerV6Address;
}

uint16_t
SyntheticPeer::kvStorePort() const {
  return impl_->kvStorePort_;
}

} // namespace openr::e2e
