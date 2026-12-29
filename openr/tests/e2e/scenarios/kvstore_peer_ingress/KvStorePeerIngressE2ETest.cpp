/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/Collect.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using AppError = apache::thrift::TApplicationException;
using Client = apache::thrift::Client<thrift::KvStoreService>;
using Clock = std::chrono::steady_clock;
constexpr char kA[] = "peer-a";
constexpr char kB[] = "peer-b";
constexpr char kArea[] = "0";
constexpr char kARecovery[] = "2001:db8:a1::/64";
constexpr auto kDeadline = std::chrono::seconds{5};
constexpr auto kConvergence = std::chrono::seconds{30};
constexpr std::size_t kMaxPressureWaves = 8;
constexpr std::string_view kSheddingReason{
    "KvStore peer has too many bytes waiting to be processed"};

Client
connect(folly::EventBase& eb, std::uint16_t port) {
  constexpr auto timeoutMs = std::chrono::milliseconds{kDeadline}.count();
  auto socket = folly::AsyncSocket::newSocket(&eb, "::1", port, timeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(timeoutMs);
  return Client{std::move(channel)};
}

thrift::KeySetParams
request(const char* peer, thrift::KeyVals values) {
  thrift::KeySetParams params;
  params.senderId() = peer;
  params.nodeIds() = {std::string{peer}};
  params.keyVals() = std::move(values);
  return params;
}

thrift::KeySetParams
announce(const char* peer, const char* cidr) {
  auto entry = createPrefixEntry(
      toIpPrefix(folly::IPAddress::createNetwork(cidr)),
      thrift::PrefixType::LOOPBACK);
  const auto [key, db] = createPrefixKeyAndDb(peer, entry, kArea);
  apache::thrift::CompactSerializer serializer;
  return request(
      peer,
      {{key.getPrefixKeyV2(),
        createThriftValue(1, peer, writeThriftObjStr(db, serializer))}});
}

thrift::KeySetParams
traffic() {
  /* One uncompressed request exceeds the 8 MiB peer queue limit. */
  constexpr std::size_t keyCount = 2048;
  const auto value = createThriftValue(1, kA, std::string(4608, 'a'));
  thrift::KeyVals keys;
  for (std::size_t i = 0; i < keyCount; ++i) {
    keys.emplace("ingress:traffic:" + std::to_string(i), value);
  }
  return request(kA, std::move(keys));
}

folly::coro::movable_task<bool>
sendUnderPressure(Client& peer, const thrift::KeySetParams& load) {
  auto result =
      co_await folly::coro::co_awaitTry(peer.co_setKvStoreKeyVals(load, kArea));
  if (result.hasException<AppError>()) {
    const auto& error = *result.exception().get_exception<AppError>();
    if (error.getType() == AppError::LOADSHEDDING &&
        std::string_view{error.what()}.find(kSheddingReason) !=
            std::string_view::npos) {
      co_return true;
    }
  }
  result.throwUnlessValue();
  co_return false;
}

folly::coro::movable_task<std::vector<bool>>
wave(Client& peer, const thrift::KeySetParams& load) {
  constexpr std::size_t count = 4;
  const auto probe = request(kA, {});
  std::vector<folly::coro::movable_task<bool>> requests;
  requests.reserve(2 * count);
  for (std::size_t i = 0; i < count; ++i) {
    requests.push_back(sendUnderPressure(peer, load));
    requests.push_back(sendUnderPressure(peer, probe));
  }
  co_return co_await folly::coro::collectAllRange(std::move(requests));
}

std::optional<thrift::UnicastRoute>
awaitAcceptedAdd(OpenrE2eLab& lab, const char* cidr) {
  const auto deadline = Clock::now() + kDeadline;
  const auto prefix = toIpPrefix(folly::IPAddress::createNetwork(cidr));
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto left =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
    const auto call = lab.awaitFibServiceCall(left);
    if (!call) {
      break;
    }
    if (!call->accepted || call->method != "addUnicastRoutes") {
      continue;
    }
    const auto route =
        std::ranges::find_if(call->routes, [&](const auto& entry) {
          return *entry.dest() == prefix;
        });
    if (route != call->routes.end()) {
      return *route;
    }
  }
  return std::nullopt;
}

void
expectFibAdd(
    OpenrE2eLab& lab,
    const char* cidr,
    const char* interface,
    const char* nextHop) {
  const auto route = awaitAcceptedAdd(lab, cidr);
  ASSERT_TRUE(route) << "FibService accepted add: " << cidr;
  ASSERT_EQ(1, route->nextHops()->size()) << cidr;
  const auto& address = *route->nextHops()->front().address();
  EXPECT_EQ(interface, address.ifName().value_or("")) << cidr;
  EXPECT_EQ(folly::IPAddress{nextHop}, toIPAddress(address)) << cidr;
}

folly::coro::movable_task<void>
checkPerPeerLimit(OpenrE2eLab& lab, folly::EventBase& eb, std::uint16_t port) {
  auto a = connect(eb, port);
  auto b = connect(eb, port);
  auto warm =
      request(kA, {{"ingress:identity", createThriftValue(1, kA, "ready")}});
  co_await a.co_setKvStoreKeyVals(warm, kArea);
  const auto load = traffic();
  const auto pressureDeadline = Clock::now() + kDeadline;
  std::string healthyPrefix;
  for (std::size_t i = 0;
       i < kMaxPressureWaves && Clock::now() < pressureDeadline;
       ++i) {
    auto prefix = "2001:db8:b1:" + std::to_string(i) + "::/64";
    const auto healthyRoute = announce(kB, prefix.c_str());
    const auto [replies, ignored] = co_await folly::coro::collectAll(
        wave(a, load), b.co_setKvStoreKeyVals(healthyRoute, kArea));
    if (std::ranges::any_of(replies, [](bool shed) { return shed; })) {
      healthyPrefix = std::move(prefix);
      break;
    }
  }
  CO_ASSERT_FALSE(healthyPrefix.empty())
      << "peer A received no typed per-peer load shedding";
  expectFibAdd(lab, healthyPrefix.c_str(), "e2e-dut-2", "fe80::202");

  const auto recoveredRoute = announce(kA, kARecovery);
  co_await a.co_setKvStoreKeyVals(recoveredRoute, kArea);
  expectFibAdd(lab, kARecovery, "e2e-dut-1", "fe80::201");
  EXPECT_TRUE(lab.awaitProgrammedRoute(
      healthyPrefix, {kB}, std::chrono::milliseconds{0}));
}

CO_TEST(KvStorePeerIngressE2ETest, LoadShedsOnlyFloodingPeerAndRecovers) {
  std::uint16_t peerPort{0};
  OpenrE2eLab lab{"ingress-dut", [&](thrift::OpenrConfig& config) {
                    peerPort = *config.thrift_server()->kvstore_peer_port();
                  }};
  lab.addPeer(kA);
  lab.addPeer(kB);
  lab.start();
  CO_ASSERT_NE(0, peerPort);
  CO_ASSERT_NE(lab.controlPort(), peerPort);
  lab.advertisePrefix(kA, "2001:db8:a0::/64");
  lab.advertisePrefix(kB, "2001:db8:b0::/64");
  CO_ASSERT_TRUE(
      lab.awaitProgrammedRoute("2001:db8:a0::/64", {kA}, kConvergence));
  CO_ASSERT_TRUE(
      lab.awaitProgrammedRoute("2001:db8:b0::/64", {kB}, kConvergence));
  lab.startFibServiceObservation();
  folly::ScopedEventBaseThread io;
  auto* eb = io.getEventBase();
  co_await co_withExecutor(eb, checkPerPeerLimit(lab, *eb, peerPort));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
