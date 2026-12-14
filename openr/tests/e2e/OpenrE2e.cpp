/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/OpenrE2eInternal.h>

#include <chrono>
#include <map>
#include <memory>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

#include <folly/io/async/AsyncSocket.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/config/Config.h>
#include <openr/tests/e2e/OpenrE2eConfig.h>
#include <openr/tests/e2e/OpenrModuleGraph.h>
#include <openr/tests/e2e/TopologyAreaConfig.h>
#include <openr/tests/mocks/MockIoProvider.h>

namespace openr::e2e {
namespace {

std::string
requireNodeName(std::string nodeName) {
  if (nodeName.empty()) {
    throw std::invalid_argument("Open/R E2E node name must not be empty");
  }
  return nodeName;
}

} // namespace

OpenrE2eLab::Impl::Impl(std::string nodeName, ConfigCustomizer customizeConfig)
    : nodeName_{requireNodeName(std::move(nodeName))},
      customizeConfig_{std::move(customizeConfig)},
      platform_{nodeName_, queues_.netlinkEvents},
      ioProvider_{std::make_shared<MockIoProvider>()} {}

OpenrE2eLab::Impl::~Impl() {
  stop();
}

const OpenrE2eLab::Impl::Peer&
OpenrE2eLab::Impl::peer(const std::string& name) const {
  const auto it = peers_.find(name);
  if (it == peers_.end()) {
    throw std::invalid_argument("Unknown Open/R E2E peer: " + name);
  }
  return it->second;
}

void
OpenrE2eLab::Impl::requireStarted() const {
  if (!started_ || stopped_) {
    throw std::logic_error("Open/R E2E lab is not running");
  }
}

uint16_t
OpenrE2eLab::Impl::controlPort() const {
  requireStarted();
  return graph_->controlPort();
}

uint16_t
OpenrE2eLab::controlPort() const {
  return impl_->controlPort();
}

void
OpenrE2eLab::Impl::reconnectControlClient() {
  controlClient_.reset();
  auto socket = folly::AsyncSocket::newSocket(
      &controlEventBase_, "::1", graph_->controlPort(), 5000);
  controlClient_ = std::make_unique<E2eCtrlClient>(
      apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
}

OpenrE2eLab::OpenrE2eLab(std::string nodeName, ConfigCustomizer customizeConfig)
    : impl_{std::make_unique<Impl>(
          std::move(nodeName), std::move(customizeConfig))} {}

OpenrE2eLab::~OpenrE2eLab() = default;

void
OpenrE2eLab::Impl::addPeer(
    const std::string& name,
    std::shared_ptr<FakeKvStoreHandler> kvStoreHandler,
    SparkEgressPacer paceSpark,
    SparkIngressObserver observeSpark) {
  if (stopped_) {
    throw std::logic_error("Open/R E2E lab has stopped");
  }
  if (name.empty() || name == nodeName_ || peers_.count(name)) {
    throw std::invalid_argument("Open/R E2E peer name must be unique");
  }

  const auto index = peers_.size() + 1;
  Peer entry{
      name,
      "e2e-dut-" + std::to_string(index),
      "e2e-peer-" + std::to_string(index),
      static_cast<int>(100 + 2 * index),
      static_cast<int>(101 + 2 * index),
      "fe80::" + std::to_string(100 + index),
      "fe80::" + std::to_string(200 + index),
      {},
      "0",
      "",
      true};
  entry.synthetic = std::make_unique<SyntheticPeer>(SyntheticPeerConfig{
      nodeName_,
      entry.name,
      entry.dutIfName,
      entry.peerIfName,
      entry.dutIfIndex,
      entry.peerIfIndex,
      entry.dutV6,
      entry.peerV6,
      kvStoreService_.port(),
      ioProvider_,
      "0",
      {},
      entry.peerIfName,
      std::move(kvStoreHandler),
      std::move(paceSpark),
      std::move(observeSpark)});
  const auto& joined = peers_.emplace(name, std::move(entry)).first->second;
  if (!started_) {
    return;
  }

  ioProvider_->addIfNameIfIndex(
      {{joined.dutIfName, joined.dutIfIndex},
       {joined.peerIfName, joined.peerIfIndex}});
  joined.synthetic->start();

  ConnectedIfPairs links;
  for (const auto& [_, p] : peers_) {
    if (p.linkUp) {
      links[p.dutIfName].emplace_back(p.peerIfName, 0);
      links[p.peerIfName].emplace_back(p.dutIfName, 0);
    }
  }
  ioProvider_->setConnectedPairs(std::move(links));

  platform_.setLink(joined.dutIfName, joined.dutIfIndex, true);
  platform_.setAddress(joined.dutIfName, joined.dutV6 + "/64", true);
}

void
OpenrE2eLab::Impl::start() {
  if (started_ || stopped_) {
    throw std::logic_error("Open/R E2E lab cannot be restarted");
  }
  started_ = true;

  try {
    ConnectedIfPairs links;
    IfNameAndifIndex interfaces;
    std::set<std::string> registered;
    for (const auto& [_, p] : peers_) {
      if (p.linkUp) {
        links[p.dutIfName].emplace_back(p.peerIfName, 0);
        links[p.peerIfName].emplace_back(p.dutIfName, 0);
      }
      if (registered.emplace(p.dutIfName).second) {
        interfaces.emplace_back(p.dutIfName, p.dutIfIndex);
      }
      if (registered.emplace(p.peerIfName).second) {
        interfaces.emplace_back(p.peerIfName, p.peerIfIndex);
      }
    }
    ioProvider_->setConnectedPairs(std::move(links));
    ioProvider_->addIfNameIfIndex(interfaces);

    platform_.start();
    for (auto& [_, p] : peers_) {
      p.synthetic->start();
    }
    auto settings = makeOpenrE2eConfig(
        nodeName_,
        platform_.fibPort(),
        kvStoreService_.port(),
        platform_.persistentStorePath(),
        topology_
            ? makeTopologyAreaConfigs(*topology_, topology_->node(nodeName_))
            : std::vector<thrift::AreaConfig>{});
    if (topology_) {
      settings.link_monitor_config()->static_interface_metrics() =
          makeTopologyInterfaceMetrics(*topology_, topology_->node(nodeName_));
    }
    if (topology_ && topology_->node(nodeName_).customizeConfig) {
      topology_->node(nodeName_).customizeConfig(settings);
    }
    if (customizeConfig_) {
      customizeConfig_(settings);
    }
    auto config = std::make_shared<Config>(std::move(settings));
    graph_ = std::make_unique<OpenrModuleGraph>(
        std::move(config),
        queues_,
        platform_,
        kvStoreService_,
        ioProvider_,
        /*manageIoProvider=*/true);
    graph_->start();

    reconnectControlClient();

    std::map<std::string, bool> interfaceUp;
    for (const auto& [_, p] : peers_) {
      interfaceUp[p.dutIfName] |= p.linkUp;
    }
    for (const auto& [_, p] : peers_) {
      platform_.setLink(p.dutIfName, p.dutIfIndex, interfaceUp.at(p.dutIfName));
      platform_.setAddress(p.dutIfName, p.dutV6 + "/64", true);
    }
  } catch (...) {
    stop();
    throw;
  }
}

void
OpenrE2eLab::Impl::stop() {
  if (stopped_) {
    return;
  }
  stopped_ = true;
  controlClient_.reset();
  for (auto& [_, p] : peers_) {
    p.synthetic->stopSpark();
  }
  graph_.reset();
  for (auto& [_, p] : peers_) {
    p.synthetic->stop();
  }
  peers_.clear();
  platform_.stop();
}

std::shared_ptr<FibProcessingPause>
OpenrE2eLab::Impl::pauseFibProcessingForTest(
    std::chrono::milliseconds timeout) {
  requireStarted();
  return graph_->pauseFibProcessingForTest(timeout);
}

std::shared_ptr<FibProcessingPause>
OpenrE2eLab::pauseFibProcessingForTest(std::chrono::milliseconds timeout) {
  return impl_->pauseFibProcessingForTest(timeout);
}

void
OpenrE2eLab::Impl::setInterfaceAddress(
    const std::string& name, const std::string& address, bool isPresent) {
  requireStarted();
  platform_.setAddress(peer(name).dutIfName, address, isPresent);
}

void
OpenrE2eLab::setInterfaceAddress(
    const std::string& name, const std::string& address, bool isPresent) {
  impl_->setInterfaceAddress(name, address, isPresent);
}

void
OpenrE2eLab::failNetlinkLinkDumps() {
  impl_->failNetlinkLinkDumps();
}

void
OpenrE2eLab::Impl::failNetlinkLinkDumps() {
  platform_.netlinkSocket().failLinkDumps();
}

bool
OpenrE2eLab::awaitNetlinkLinkDumpFailure(std::chrono::milliseconds timeout) {
  return impl_->awaitNetlinkLinkDumpFailure(timeout);
}

bool
OpenrE2eLab::Impl::awaitNetlinkLinkDumpFailure(
    std::chrono::milliseconds timeout) {
  requireStarted();
  return platform_.netlinkSocket().awaitLinkDumpFailure(timeout);
}

void
OpenrE2eLab::restoreNetlinkDumpWithAddressReplacement(
    const std::string& name,
    const std::string& oldAddress,
    const std::string& newAddress) {
  impl_->restoreNetlinkDumpWithAddressReplacement(name, oldAddress, newAddress);
}

void
OpenrE2eLab::Impl::restoreNetlinkDumpWithAddressReplacement(
    const std::string& name,
    const std::string& oldAddress,
    const std::string& newAddress) {
  requireStarted();
  platform_.netlinkSocket().restoreLinkDumpsWithAddressReplacement(
      peer(name).dutIfIndex, oldAddress, newAddress);
}

void
OpenrE2eLab::Impl::setPeerSparkAvailable(
    const std::string& name, bool available) {
  requireStarted();
  peer(name).synthetic->setOperational(available);
}

void
OpenrE2eLab::setPeerSparkAvailable(const std::string& name, bool available) {
  impl_->setPeerSparkAvailable(name, available);
}

void
OpenrE2eLab::restartPeerDiscovery(const std::string& name) {
  setPeerSparkAvailable(name, /*available=*/true);
}

void
OpenrE2eLab::Impl::setPeerSparkRestart(
    const std::string& name, bool restarting) {
  requireStarted();
  auto& router = *peer(name).synthetic;
  if (restarting) {
    router.beginGracefulRestart();
  } else {
    router.resumeSpark();
  }
}

void
OpenrE2eLab::beginPeerGracefulRestart(const std::string& name) {
  impl_->setPeerSparkRestart(name, /*restarting=*/true);
}

void
OpenrE2eLab::resumePeerSpark(const std::string& name) {
  impl_->setPeerSparkRestart(name, /*restarting=*/false);
}

void
OpenrE2eLab::Impl::setPeerHoldAdjacency(const std::string& name, bool hold) {
  requireStarted();
  peer(name).synthetic->setHoldAdjacency(hold);
}

void
OpenrE2eLab::setPeerHoldAdjacency(const std::string& name, bool hold) {
  impl_->setPeerHoldAdjacency(name, hold);
}

void
OpenrE2eLab::Impl::advertiseLocalPrefix(const std::string& cidr) {
  requireStarted();
  const std::vector<thrift::PrefixEntry> entries{
      createPrefixEntry(toIpPrefix(folly::IPAddress::createNetwork(cidr)))};
  controlClient_->sync_advertisePrefixes(entries);
}

void
OpenrE2eLab::Impl::withdrawLocalPrefix(const std::string& cidr) {
  requireStarted();
  const std::vector<thrift::PrefixEntry> entries{
      createPrefixEntry(toIpPrefix(folly::IPAddress::createNetwork(cidr)))};
  controlClient_->sync_withdrawPrefixes(entries);
}

void
OpenrE2eLab::Impl::restartFibService() {
  requireStarted();
  if (!platform_.waitForFibServiceKeepaliveCalls(2, std::chrono::seconds{10})) {
    throw std::runtime_error("FibService keepalive did not initialize");
  }
  platform_.restartFibService();
}

void
OpenrE2eLab::Impl::setFibServiceAvailable(bool isAvailable) {
  requireStarted();
  platform_.setFibServiceAvailable(isAvailable);
}

void
OpenrE2eLab::Impl::setFibServiceWriteHealthy(bool isHealthy) {
  platform_.setFibServiceWriteHealthy(isHealthy);
}

void
OpenrE2eLab::setFibServiceWriteHealthy(bool isHealthy) {
  impl_->setFibServiceWriteHealthy(isHealthy);
}

void
OpenrE2eLab::Impl::setFibServiceRejectedPrefixes(
    const std::vector<std::string>& prefixes) {
  std::vector<folly::CIDRNetwork> rejected;
  rejected.reserve(prefixes.size());
  for (const auto& prefix : prefixes) {
    rejected.push_back(folly::IPAddress::createNetwork(prefix));
  }
  platform_.setFibServiceRejectedPrefixes(rejected);
}

void
OpenrE2eLab::setFibServiceRejectedPrefixes(
    const std::vector<std::string>& prefixes) {
  impl_->setFibServiceRejectedPrefixes(prefixes);
}

void
OpenrE2eLab::Impl::failNextFibServiceStaleSyncDelete(const std::string& cidr) {
  platform_.failNextFibServiceStaleSyncDelete(
      folly::IPAddress::createNetwork(cidr));
}

void
OpenrE2eLab::failNextFibServiceStaleSyncDelete(const std::string& cidr) {
  impl_->failNextFibServiceStaleSyncDelete(cidr);
}

void
OpenrE2eLab::Impl::setLinkMetric(const std::string& name, std::int32_t metric) {
  requireStarted();
  controlClient_->sync_setInterfaceMetric(peer(name).dutIfName, metric);
}

void
OpenrE2eLab::Impl::clearLinkMetric(const std::string& name) {
  requireStarted();
  controlClient_->sync_unsetInterfaceMetric(peer(name).dutIfName);
}

void
OpenrE2eLab::addPeer(
    const std::string& name,
    std::shared_ptr<FakeKvStoreHandler> kvStoreHandler,
    SparkEgressPacer paceSpark,
    SparkIngressObserver observeSpark) {
  impl_->addPeer(
      name,
      std::move(kvStoreHandler),
      std::move(paceSpark),
      std::move(observeSpark));
}

void
OpenrE2eLab::start() {
  impl_->start();
}

void
OpenrE2eLab::stop() {
  impl_->stop();
}

void
OpenrE2eLab::advertiseLocalPrefix(const std::string& cidr) {
  impl_->advertiseLocalPrefix(cidr);
}

void
OpenrE2eLab::withdrawLocalPrefix(const std::string& cidr) {
  impl_->withdrawLocalPrefix(cidr);
}

void
OpenrE2eLab::restartFibService() {
  impl_->restartFibService();
}

void
OpenrE2eLab::setFibServiceAvailable(bool isAvailable) {
  impl_->setFibServiceAvailable(isAvailable);
}

void
OpenrE2eLab::setLinkMetric(const std::string& peer, std::int32_t metric) {
  impl_->setLinkMetric(peer, metric);
}

void
OpenrE2eLab::clearLinkMetric(const std::string& peer) {
  impl_->clearLinkMetric(peer);
}

} // namespace openr::e2e
