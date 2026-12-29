/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/AsyncTimeout.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/FibService.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/MultiNodeLab.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Node = MultiNodeLab::Node;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using FibClient = apache::thrift::Client<thrift::FibService>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
constexpr auto kTimeout = 20s;
constexpr auto kOpenr = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kArea[] = "0";
constexpr char kSubject[] = "2001:db8:b1::/64";
constexpr char kControl[] = "2001:db8:c1::/64";
constexpr char kMarker[] = "2001:db8:c2::/64";

struct Hop {
  const char* interface;
  const char* address;
};
constexpr Hop kDirect{"a-b", "fe80::b"};
constexpr Hop kTransit{"a-c", "fe80::c:a"};

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 2000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

std::string
prefixKey(const char* origin, const char* cidr) {
  return PrefixKey(origin, folly::IPAddress::createNetwork(cidr), kArea)
      .getPrefixKeyV2();
}

class IngressUpdates {
 public:
  explicit IngressUpdates(uint16_t port) {
    auto* evb = thread_.getEventBase();
    folly::coro::blockingWait(co_withExecutor(evb, subscribe(port)));
  }

  ~IngressUpdates() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this] {
      stream_.reset();
      client_.reset();
    });
  }

  std::vector<thrift::Publication>
  through(const std::string& marker) {
    return folly::coro::blockingWait(co_withExecutor(
        thread_.getEventBase(), folly::coro::timeout(read(marker), kTimeout)));
  }

 private:
  folly::coro::movable_task<void>
  subscribe(uint16_t port) {
    client_ =
        std::make_unique<CtrlClient>(connect(*thread_.getEventBase(), port));
    auto reply = co_await client_->co_subscribeAndGetKvStore();
    stream_.emplace(std::move(reply.stream).toAsyncGenerator());
  }

  folly::coro::movable_task<std::vector<thrift::Publication>>
  read(const std::string& marker) {
    std::vector<thrift::Publication> events;
    while (auto pub = co_await stream_->next()) {
      const auto it = pub->keyVals()->find(marker);
      const bool found = it != pub->keyVals()->end() && it->second.value();
      events.push_back(std::move(*pub));
      if (found) {
        co_return events;
      }
    }
    throw std::runtime_error("Ingress KvStore stream ended before " + marker);
  }

  folly::ScopedEventBaseThread thread_;
  std::unique_ptr<CtrlClient> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::Publication&&>> stream_;
};

bool
peerIs(KvClient& client, const char* peer, bool up) {
  thrift::PeersMap peers;
  client.sync_getKvStorePeersArea(peers, kArea);
  const auto it = peers.find(peer);
  return up ? it != peers.end() &&
          *it->second.state() == thrift::KvStorePeerState::INITIALIZED
            : it == peers.end();
}

bool
awaitTriangle(KvClient& a, KvClient& b, KvClient& c, bool directUp) {
  const auto deadline = Clock::now() + kTimeout;
  folly::EventBase evb;
  auto timer = folly::AsyncTimeout::make(
      evb, [&evb]() noexcept { evb.terminateLoopSoon(); });
  while (
      !(peerIs(a, "B", directUp) && peerIs(b, "A", directUp) &&
        peerIs(a, "C", true) && peerIs(c, "A", true) && peerIs(b, "C", true) &&
        peerIs(c, "B", true))) {
    if (Clock::now() >= deadline || !timer->scheduleTimeout(20ms)) {
      return false;
    }
    evb.loopForever();
  }
  return true;
}

const thrift::UnicastRoute*
findRoute(const std::vector<thrift::UnicastRoute>& routes, const char* cidr) {
  const auto prefix = folly::IPAddress::createNetwork(cidr);
  const auto it = std::ranges::find_if(routes, [&](const auto& route) {
    return toIPNetwork(*route.dest()) == prefix;
  });
  return it == routes.end() ? nullptr : &*it;
}

void
expectHop(const thrift::UnicastRoute* route, Hop hop) {
  ASSERT_NE(nullptr, route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& nextHop = *route->nextHops()->front().address();
  EXPECT_EQ(hop.interface, nextHop.ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{hop.address}, toIPAddress(nextHop));
}

void
expectFib(MultiNodeLab& lab, const char* cidr, std::optional<Hop> hop) {
  const auto deadline = Clock::now() + kTimeout;
  const auto target = folly::IPAddress::createNetwork(cidr);
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibCall(
        Node::A, std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(call) << cidr;
    ASSERT_TRUE(call->accepted);
    EXPECT_EQ(kOpenr, call->clientId);
    ASSERT_NE("syncFib", call->method) << "Unexpected replacement sync";
    if (call->method == "deleteUnicastRoutes") {
      for (const auto& prefix : call->prefixes) {
        EXPECT_NE(
            folly::IPAddress::createNetwork(kControl), toIPNetwork(prefix));
        if (toIPNetwork(prefix) == target) {
          EXPECT_FALSE(hop) << "Unexpected delete of " << cidr;
          return;
        }
        EXPECT_NE(
            folly::IPAddress::createNetwork(kSubject), toIPNetwork(prefix));
      }
    } else if (const auto* route = findRoute(call->routes, cidr)) {
      ASSERT_TRUE(hop) << "Unexpected add of " << cidr;
      EXPECT_EQ("addUnicastRoutes", call->method);
      expectHop(route, *hop);
      return;
    }
  }
  FAIL() << "No FibService event for " << cidr;
}

void
expectTable(FibClient& client, std::optional<Hop> subject) {
  std::vector<thrift::UnicastRoute> routes;
  client.sync_getRouteTableByClient(routes, kOpenr);
  expectHop(findRoute(routes, kControl), kTransit);
  const auto* route = findRoute(routes, kSubject);
  if (subject) {
    expectHop(route, *subject);
  } else {
    EXPECT_EQ(nullptr, route);
  }
}

void
expectValue(
    const thrift::Publication& pub, const std::string& key, bool withdrawn) {
  EXPECT_EQ(kArea, *pub.area());
  const auto& value = pub.keyVals()->at(key);
  EXPECT_EQ("B", *value.originatorId());
  ASSERT_TRUE(value.value());
  const auto db =
      apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
          *value.value());
  EXPECT_EQ("B", *db.thisNodeName());
  EXPECT_EQ(withdrawn, *db.deletePrefix());
  ASSERT_EQ(1, db.prefixEntries()->size());
  const auto& entry = db.prefixEntries()->front();
  EXPECT_EQ(
      folly::IPAddress::createNetwork(kSubject), toIPNetwork(*entry.prefix()));
  if (!withdrawn) {
    EXPECT_EQ(thrift::PrefixType::LOOPBACK, *entry.type());
  }
  EXPECT_TRUE(entry.area_stack()->empty());
}

TEST(MultiNodeTriangleE2ETest, DeliversNewVersionsOverLiveTransitAfterCut) {
  MultiNodeLab lab{MultiNodeLab::TransitMode::IPV6_TRIANGLE};
  for (const auto node : {Node::A, Node::B, Node::C}) {
    const auto startup = lab.awaitFibCall(node, kTimeout);
    ASSERT_TRUE(startup && startup->accepted);
    EXPECT_EQ("syncFib", startup->method);
    EXPECT_EQ(kOpenr, startup->clientId);
  }
  folly::EventBase evb;
  KvClient a{connect(evb, lab.kvStorePort(Node::A))};
  KvClient b{connect(evb, lab.kvStorePort(Node::B))};
  KvClient c{connect(evb, lab.kvStorePort(Node::C))};
  FibClient fib{connect(evb, lab.fibPort(Node::A))};
  ASSERT_TRUE(awaitTriangle(a, b, c, /*directUp=*/true));
  IngressUpdates ingress{lab.controlPort(Node::A)};
  const auto key = prefixKey("B", kSubject);
  lab.setPrefix(Node::C, kControl, /*advertised=*/true);
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kControl, kTransit));
  lab.setPrefix(Node::B, kSubject, /*advertised=*/true);
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kSubject, kDirect));
  const auto live = ingress.through(key).back();
  ASSERT_NO_FATAL_FAILURE(expectValue(live, key, /*withdrawn=*/false));
  const auto path = live.nodeIds().to_optional();
  const std::vector<std::string> direct{"B", "A"};
  const std::vector<std::string> transit{"B", "C", "A"};
  ASSERT_TRUE(path == direct || path == transit)
      << testing::PrintToString(path);
  RecordProperty("steady_state_sender_path", path == direct ? "B,A" : "B,C,A");
  ASSERT_NO_FATAL_FAILURE(expectTable(fib, kDirect));

  lab.setTransitLink(/*isUp=*/false);
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kSubject, kTransit));
  ASSERT_TRUE(awaitTriangle(a, b, c, /*directUp=*/false));
  lab.setPrefix(Node::C, kMarker, /*advertised=*/true);
  for (const auto& pub : ingress.through(prefixKey("C", kMarker))) {
    const auto it = pub.keyVals()->find(key);
    EXPECT_TRUE(it == pub.keyVals()->end() || !it->second.value());
  }
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kMarker, kTransit));
  ASSERT_NO_FATAL_FAILURE(expectTable(fib, kTransit));

  lab.setPrefix(Node::B, kSubject, /*advertised=*/false);
  const auto tombstone = ingress.through(key).back();
  ASSERT_NO_FATAL_FAILURE(expectValue(tombstone, key, /*withdrawn=*/true));
  EXPECT_EQ(transit, tombstone.nodeIds().to_optional());
  EXPECT_GT(
      *tombstone.keyVals()->at(key).version(),
      *live.keyVals()->at(key).version());
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kSubject, std::nullopt));
  ASSERT_NO_FATAL_FAILURE(expectTable(fib, std::nullopt));

  lab.setPrefix(Node::B, kSubject, /*advertised=*/true);
  const auto updated = ingress.through(key).back();
  ASSERT_NO_FATAL_FAILURE(expectValue(updated, key, /*withdrawn=*/false));
  EXPECT_EQ(transit, updated.nodeIds().to_optional());
  EXPECT_GT(
      *updated.keyVals()->at(key).version(),
      *tombstone.keyVals()->at(key).version());
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kSubject, kTransit));
  ASSERT_NO_FATAL_FAILURE(expectTable(fib, kTransit));

  lab.setTransitLink(/*isUp=*/true);
  ASSERT_NO_FATAL_FAILURE(expectFib(lab, kSubject, kDirect));
  ASSERT_TRUE(awaitTriangle(a, b, c, /*directUp=*/true));
  ASSERT_NO_FATAL_FAILURE(expectTable(fib, kDirect));
}

} // namespace
} // namespace openr::e2e
