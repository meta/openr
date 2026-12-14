/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/MultiNodeLab.h>

#include <algorithm>
#include <stdexcept>
#include <thread>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/config/Config.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/tests/e2e/OpenrE2eConfig.h>
#include <openr/tests/e2e/OpenrKvStoreService.h>
#include <openr/tests/e2e/OpenrModuleGraph.h>
#include <openr/tests/e2e/OpenrQueueBundle.h>
#include <openr/tests/e2e/SyntheticPeer.h>
#include <openr/tests/e2e/TestPlatform.h>
#include <openr/tests/mocks/MockIoProvider.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using Clock = std::chrono::steady_clock;
using TransitMode = MultiNodeLab::TransitMode;

struct Endpoint {
  const char* name;
  int index;
  const char* address;
};

constexpr Endpoint kAb{"a-b", 101, "fe80::a"};
constexpr Endpoint kBa{"b-a", 102, "fe80::b"};
constexpr Endpoint kBs{"b-s", 103, "fe80::c"};
constexpr Endpoint kSb{"s-b", 104, "fe80::d"};
constexpr Endpoint kSyncLocal{"a-sync", 105, "fe80::e"};
constexpr Endpoint kSyncRemote{"e-sync", 106, "fe80::f"};
constexpr Endpoint kAc{"a-c", 107, "fe80::a:c"};
constexpr Endpoint kCa{"c-a", 108, "fe80::c:a"};
constexpr Endpoint kBc{"b-c", 109, "fe80::b:c"};
constexpr Endpoint kCb{"c-b", 110, "fe80::c:b"};

struct RealNode {
  explicit RealNode(std::string nodeName) : name{std::move(nodeName)} {}

  void
  start(
      const std::shared_ptr<MockIoProvider>& io,
      TransitMode mode,
      const thrift::FabricConfig* fabric) {
    platform.startFibServiceObservation();
    platform.start();
    const auto& path = platform.persistentStorePath();
    auto settings =
        makeOpenrE2eConfig(name, platform.fibPort(), kvStore.port(), path);
    settings.enable_rib_policy() = false;
    if (fabric) {
      settings.fabric_config() = *fabric;
    }
    if (mode == TransitMode::NATIVE_IPV4 ||
        mode == TransitMode::IPV4_OVER_IPV6) {
      settings.enable_v4() = true;
      settings.v4_over_v6_nexthop() = mode == TransitMode::IPV4_OVER_IPV6;
    }
    const auto config = std::make_shared<Config>(std::move(settings));
    graph = std::make_unique<OpenrModuleGraph>(
        config, queues, platform, kvStore, io, /*manageIoProvider=*/false);
    graph->start();
    constexpr int kRpcTimeoutMs = 5000;
    auto socket = folly::AsyncSocket::newSocket(
        &eventBase, "::1", graph->controlPort(), kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    control = std::make_unique<CtrlClient>(std::move(channel));
  }

  void
  linkUp(const Endpoint& endpoint) {
    const auto cidr = std::string{endpoint.address} + "/64";
    platform.setLink(endpoint.name, endpoint.index, /*isUp=*/true);
    platform.setAddress(endpoint.name, cidr, /*isPresent=*/true);
  }

  std::string name;
  OpenrQueueBundle queues;
  TestPlatform platform{name, queues.netlinkEvents};
  OpenrKvStoreService kvStore;
  folly::EventBase eventBase;
  std::unique_ptr<OpenrModuleGraph> graph;
  std::unique_ptr<CtrlClient> control;
};

SyntheticPeerConfig
peerConfig(
    const RealNode& node,
    const Endpoint& local,
    const Endpoint& remote,
    const std::shared_ptr<MockIoProvider>& io,
    const MultiNodeLab::BbfConfig* bbf) {
  return SyntheticPeerConfig{
      .nodeName = node.name,
      .peerName = bbf ? bbf->ebName : "S",
      .dutIfName = local.name,
      .peerIfName = remote.name,
      .dutIfIndex = local.index,
      .peerIfIndex = remote.index,
      .dutV6Address = local.address,
      .peerV6Address = remote.address,
      .dutKvStorePort = node.kvStore.port(),
      .ioProvider = io,
      .initialKeyVals = {},
      .transportIfName = {},
      .kvStoreHandler = bbf ? bbf->ebStore : nullptr};
}

} // namespace

class MultiNodeLab::Impl {
 public:
  explicit Impl(const BbfConfig* bbf = nullptr)
      : a{bbf ? bbf->spineName : "A"},
        b{bbf ? bbf->leafName : "B"},
        s{peerConfig(b, kBs, kSb, io, bbf)} {
    if (bbf) {
      syncPeer = std::make_unique<SyntheticPeer>(
          peerConfig(a, kSyncLocal, kSyncRemote, io, bbf));
    }
  }

  void
  start(TransitMode mode, const thrift::FabricConfig* fabric = nullptr) {
    useSynthetic = mode == TransitMode::IPV6_ONLY;
    if (mode == TransitMode::IPV6_TRIANGLE) {
      c = std::make_unique<RealNode>("C");
      io->addIfNameIfIndex({
          {kAc.name, kAc.index},
          {kCa.name, kCa.index},
          {kBc.name, kBc.index},
          {kCb.name, kCb.index},
      });
    }
    io->addIfNameIfIndex({
        {kAb.name, kAb.index},
        {kBa.name, kBa.index},
        {kBs.name, kBs.index},
        {kSb.name, kSb.index},
    });
    if (syncPeer) {
      io->addIfNameIfIndex({
          {kSyncLocal.name, kSyncLocal.index},
          {kSyncRemote.name, kSyncRemote.index},
      });
    }
    externalUp = useSynthetic && !syncPeer;
    refreshConnectivity();
    ioThread = std::thread([this] { io->start(); });
    io->waitUntilRunning();
    if (useSynthetic) {
      s.start();
    }
    if (syncPeer) {
      syncPeer->start();
    }
    a.start(io, mode, fabric);
    b.start(io, mode, fabric);
    a.linkUp(kAb);
    b.linkUp(kBa);
    if (c) {
      c->start(io, mode, fabric);
      a.linkUp(kAc);
      c->linkUp(kCa);
      b.linkUp(kBc);
      c->linkUp(kCb);
    }
    if (externalUp) {
      b.linkUp(kBs);
    }
  }

  void
  refreshConnectivity() {
    ConnectedIfPairs links;
    if (externalUp) {
      links[kBs.name].emplace_back(kSb.name, 0);
      links[kSb.name].emplace_back(kBs.name, 0);
    }
    if (syncUp) {
      links[kSyncLocal.name].emplace_back(kSyncRemote.name, 0);
      links[kSyncRemote.name].emplace_back(kSyncLocal.name, 0);
    }
    if (transitUp) {
      links[kAb.name].emplace_back(kBa.name, 0);
      links[kBa.name].emplace_back(kAb.name, 0);
    }
    if (c) {
      links[kAc.name].emplace_back(kCa.name, 0);
      links[kCa.name].emplace_back(kAc.name, 0);
      links[kBc.name].emplace_back(kCb.name, 0);
      links[kCb.name].emplace_back(kBc.name, 0);
    }
    io->setConnectedPairs(std::move(links));
  }

  ~Impl() {
    s.stopSpark();
    if (syncPeer) {
      syncPeer->stopSpark();
    }
    a.graph.reset();
    b.graph.reset();
    if (c) {
      c->graph.reset();
    }
    if (ioThread.joinable()) {
      io->stop();
      ioThread.join();
    }
  }

  RealNode&
  realNode(Node node) {
    if (node == Node::C && c) {
      return *c;
    }
    if (node != Node::A && node != Node::B) {
      throw std::invalid_argument("Real router is absent in this lab");
    }
    return node == Node::A ? a : b;
  }

  SyntheticPeer&
  syntheticPeer() {
    if (!useSynthetic) {
      throw std::invalid_argument("Synthetic peer is absent in this lab");
    }
    return s;
  }

  std::shared_ptr<MockIoProvider> io{std::make_shared<MockIoProvider>()};
  RealNode a;
  RealNode b;
  std::unique_ptr<RealNode> c;
  SyntheticPeer s;
  std::unique_ptr<SyntheticPeer> syncPeer;
  bool useSynthetic{false};
  bool transitUp{true};
  bool externalUp{false};
  bool syncUp{false};
  std::thread ioThread;
};

MultiNodeLab::MultiNodeLab() : MultiNodeLab{TransitMode::IPV6_ONLY} {}

MultiNodeLab::MultiNodeLab(TransitMode mode) : impl_{std::make_unique<Impl>()} {
  impl_->start(mode);
}

MultiNodeLab::MultiNodeLab(
    const BbfConfig& bbf, const thrift::FabricConfig& fabric)
    : impl_{std::make_unique<Impl>(&bbf)} {
  impl_->start(TransitMode::IPV6_ONLY, &fabric);
}

MultiNodeLab::~MultiNodeLab() = default;

void
MultiNodeLab::setTransitLink(bool isUp) {
  impl_->transitUp = isUp;
  impl_->refreshConnectivity();
  impl_->a.platform.setLink(kAb.name, kAb.index, isUp);
  impl_->b.platform.setLink(kBa.name, kBa.index, isUp);
}

void
MultiNodeLab::cutTransitAt(Node node) {
  if (node != Node::A && node != Node::B) {
    throw std::invalid_argument("The transit link connects A and B");
  }
  auto& router = impl_->realNode(node);
  const auto& endpoint = node == Node::A ? kAb : kBa;
  impl_->transitUp = false;
  impl_->refreshConnectivity();
  router.platform.setLink(endpoint.name, endpoint.index, /*isUp=*/false);
}

void
MultiNodeLab::bringUpExternalLink() {
  impl_->syntheticPeer();
  impl_->externalUp = true;
  impl_->refreshConnectivity();
  impl_->b.linkUp(kBs);
}

void
MultiNodeLab::setSyncLane(bool isUp) {
  if (!impl_->syncPeer) {
    throw std::logic_error("Sync lane requires the BBF fixture");
  }
  impl_->syncUp = isUp;
  impl_->refreshConnectivity();
  if (isUp) {
    impl_->a.linkUp(kSyncLocal);
  } else {
    impl_->a.platform.setLink(
        kSyncLocal.name, kSyncLocal.index, /*isUp=*/false);
  }
}

void
MultiNodeLab::setTransitAddress(
    Node node, const std::string& cidr, bool isPresent) {
  if (node != Node::A && node != Node::B) {
    throw std::invalid_argument("The transit link connects A and B");
  }
  auto& router = impl_->realNode(node);
  const auto& endpoint = node == Node::A ? kAb : kBa;
  router.platform.setAddress(endpoint.name, cidr, isPresent);
}

uint16_t
MultiNodeLab::controlPort(Node observer) const {
  return impl_->realNode(observer).graph->controlPort();
}

uint16_t
MultiNodeLab::kvStorePort(Node observer) const {
  return observer == Node::S ? impl_->syntheticPeer().kvStorePort()
                             : impl_->realNode(observer).kvStore.port();
}

uint16_t
MultiNodeLab::fibPort(Node observer) const {
  return impl_->realNode(observer).platform.fibPort();
}

void
MultiNodeLab::setPrefix(Node origin, const std::string& cidr, bool advertised) {
  if (origin == Node::S) {
    if (advertised) {
      impl_->syntheticPeer().advertisePrefix(cidr);
    } else {
      impl_->syntheticPeer().withdrawPrefix(cidr);
    }
    return;
  }
  const std::vector<thrift::PrefixEntry> entries{
      createPrefixEntry(toIpPrefix(folly::IPAddress::createNetwork(cidr)))};
  auto& client = *impl_->realNode(origin).control;
  if (advertised) {
    client.sync_advertisePrefixes(entries);
  } else {
    client.sync_withdrawPrefixes(entries);
  }
}

bool
MultiNodeLab::awaitAPrefixAtS(
    const std::string& cidr, bool advertised, Timeout timeout) const {
  const auto prefix = folly::IPAddress::createNetwork(cidr);
  const auto deadline = Clock::now() + timeout;
  folly::EventBase eventBase;
  auto timer = folly::AsyncTimeout::make(
      eventBase, [&eventBase]() noexcept { eventBase.terminateLoopSoon(); });
  while (!impl_->syntheticPeer().receivedPrefix(
      impl_->a.name, prefix, advertised)) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return false;
    }
    if (!timer->scheduleTimeout(std::min(10ms, remaining))) {
      throw std::runtime_error("Could not schedule S's KvStore observation");
    }
    eventBase.loopForever();
  }
  return true;
}

std::optional<MockNetlinkFibHandler::UnicastCall>
MultiNodeLab::awaitFibCall(Node observer, std::chrono::milliseconds timeout) {
  return impl_->realNode(observer).platform.awaitFibServiceCall(timeout);
}

} // namespace openr::e2e
