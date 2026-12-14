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

struct Endpoint {
  const char* name;
  int index;
  const char* address;
};

constexpr Endpoint kAb{"a-b", 101, "fe80::a"};
constexpr Endpoint kBa{"b-a", 102, "fe80::b"};
constexpr Endpoint kBs{"b-s", 103, "fe80::c"};
constexpr Endpoint kSb{"s-b", 104, "fe80::d"};

struct RealNode {
  explicit RealNode(std::string nodeName) : name{std::move(nodeName)} {}

  void
  start(const std::shared_ptr<MockIoProvider>& io) {
    platform.startFibServiceObservation();
    platform.start();
    const auto& path = platform.persistentStorePath();
    auto settings =
        makeOpenrE2eConfig(name, platform.fibPort(), kvStore.port(), path);
    settings.enable_rib_policy() = false;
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

} // namespace

class MultiNodeLab::Impl {
 public:
  void
  start() {
    io->addIfNameIfIndex({
        {kAb.name, kAb.index},
        {kBa.name, kBa.index},
        {kBs.name, kBs.index},
        {kSb.name, kSb.index},
    });
    setTransitConnectivity(/*isUp=*/true);
    ioThread = std::thread([this] { io->start(); });
    io->waitUntilRunning();
    s.start();
    a.start(io);
    b.start(io);
    a.linkUp(kAb);
    b.linkUp(kBa);
    b.linkUp(kBs);
  }

  void
  setTransitConnectivity(bool isUp) {
    ConnectedIfPairs links{
        {kBs.name, {{kSb.name, 0}}}, {kSb.name, {{kBs.name, 0}}}};
    if (isUp) {
      links[kAb.name].emplace_back(kBa.name, 0);
      links[kBa.name].emplace_back(kAb.name, 0);
    }
    io->setConnectedPairs(std::move(links));
  }

  ~Impl() {
    s.stopSpark();
    a.graph.reset();
    b.graph.reset();
    if (ioThread.joinable()) {
      io->stop();
      ioThread.join();
    }
  }

  RealNode&
  realNode(Node node) {
    if (node == Node::S) {
      throw std::invalid_argument("Expected a real router: A or B");
    }
    return node == Node::A ? a : b;
  }

  std::shared_ptr<MockIoProvider> io{std::make_shared<MockIoProvider>()};
  RealNode a{"A"};
  RealNode b{"B"};
  SyntheticPeer s{SyntheticPeerConfig{
      .nodeName = b.name,
      .peerName = "S",
      .dutIfName = kBs.name,
      .peerIfName = kSb.name,
      .dutIfIndex = kBs.index,
      .peerIfIndex = kSb.index,
      .dutV6Address = kBs.address,
      .peerV6Address = kSb.address,
      .dutKvStorePort = b.kvStore.port(),
      .ioProvider = io,
      .initialKeyVals = {},
      .transportIfName = {}}};
  std::thread ioThread;
};

MultiNodeLab::MultiNodeLab() : impl_{std::make_unique<Impl>()} {
  impl_->start();
}

MultiNodeLab::~MultiNodeLab() = default;

void
MultiNodeLab::setTransitLink(bool isUp) {
  impl_->setTransitConnectivity(isUp);
  impl_->a.platform.setLink(kAb.name, kAb.index, isUp);
  impl_->b.platform.setLink(kBa.name, kBa.index, isUp);
}

uint16_t
MultiNodeLab::kvStorePort(Node observer) const {
  return observer == Node::S ? impl_->s.kvStorePort()
                             : impl_->realNode(observer).kvStore.port();
}

void
MultiNodeLab::setPrefix(Node origin, const std::string& cidr, bool advertised) {
  if (origin == Node::S) {
    if (advertised) {
      impl_->s.advertisePrefix(cidr);
    } else {
      impl_->s.withdrawPrefix(cidr);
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
  while (!impl_->s.receivedPrefix(impl_->a.name, prefix, advertised)) {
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
