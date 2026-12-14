/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/FibService.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using FibClient = apache::thrift::Client<thrift::FibService>;
constexpr auto kTimeout = 20s;
constexpr auto kRpcTimeoutMs = 5000;
constexpr auto kOpenrClient =
    static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "peer";
constexpr char kPeerIf[] = "to-peer";
constexpr char kPeerHop[] = "fe80::a2";
constexpr char kStaleIf[] = "old-peer";
constexpr char kStaleHop[] = "fe80::ff";
constexpr char kStale[] = "2001:db8:11::1/128";
constexpr char kControl[] = "2001:db8:12::/64";
constexpr char kLive[] = "2001:db8:13::/64";

Topology
makeTopology(OpenrE2eLab::ConfigCustomizer configure) {
  NodeOptions router;
  router.customizeConfig = std::move(configure);
  LinkOptions link;
  link.first.interfaceName = kPeerIf;
  link.first.addresses = {
      folly::IPAddress::createNetwork("fe80::a1/64", -1, /*mask=*/false)};
  link.second.addresses = {
      folly::IPAddress::createNetwork("fe80::a2/64", -1, /*mask=*/false)};
  return TopologyBuilder{"fib-stale-delete"}
      .realNode(kDut, router)
      .syntheticNode(kPeer)
      .link(kDut, kPeer, link)
      .build();
}

void
seedStaleRoute(std::uint16_t port) {
  folly::EventBase evb;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  FibClient client{std::move(channel)};

  thrift::NextHopThrift hop;
  hop.address() = toBinaryAddress(folly::IPAddress{kStaleHop});
  hop.address()->ifName() = kStaleIf;
  thrift::UnicastRoute stale;
  stale.dest() = toIpPrefix(kStale);
  stale.nextHops() = {std::move(hop)};
  client.sync_addUnicastRoutes(kOpenrClient, {stale});

  std::vector<thrift::UnicastRoute> initialTable;
  client.sync_getRouteTableByClient(initialTable, kOpenrClient);
  if (initialTable != std::vector{stale}) {
    throw std::runtime_error("FibService did not retain the seeded route");
  }
}

class StaleDeleteLab final {
 public:
  StaleDeleteLab()
      : lab{makeTopology([this](thrift::OpenrConfig& config) {
          thrift::OriginatedPrefix control;
          control.prefix() = kControl;
          control.minimum_supporting_routes() = 0;
          control.install_to_fib() = true;
          config.originated_prefixes() = std::vector{std::move(control)};

          /* This loopback FibService is running before the new graph starts. */
          seedStaleRoute(*config.fib_port());
          lab.failNextFibServiceStaleSyncDelete(kStale);
          lab.startFibServiceObservation();
        })} {}

  OpenrE2eLab lab;
};

TEST(FibStaleDeleteE2ETest, FirstPartialSyncRetriesOnlyTheRetainedStaleDelete) {
  StaleDeleteLab setup;
  auto& lab = setup.lab;
  lab.start();

  const auto sync = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(sync);
  EXPECT_EQ("syncFib", sync->method);
  EXPECT_EQ(kOpenrClient, sync->clientId);
  EXPECT_FALSE(sync->accepted);
  EXPECT_EQ(std::vector<std::string>{kControl}, sync->prefixes);
  EXPECT_EQ(std::vector<std::string>{kControl}, sync->acceptedPrefixes);
  EXPECT_TRUE(sync->failedAddPrefixes.empty());
  EXPECT_EQ(std::vector<std::string>{kStale}, sync->failedDeletePrefixes);
  EXPECT_EQ(std::optional<std::string>{kStale}, sync->retainedStaleSyncDelete);
  ASSERT_EQ(1, sync->routes.size());
  EXPECT_EQ(toIpPrefix(kControl), *sync->routes.front().dest());
  EXPECT_TRUE(sync->routes.front().nextHops()->empty());

  const auto retry = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(retry);
  EXPECT_EQ("deleteUnicastRoutes", retry->method);
  EXPECT_EQ(kOpenrClient, retry->clientId);
  EXPECT_TRUE(retry->accepted);
  EXPECT_EQ(std::vector<std::string>{kStale}, retry->prefixes);
  EXPECT_EQ(std::vector<std::string>{kStale}, retry->acceptedPrefixes);
  EXPECT_TRUE(retry->failedAddPrefixes.empty());
  EXPECT_TRUE(retry->failedDeletePrefixes.empty());
  EXPECT_TRUE(retry->routes.empty());
  EXPECT_TRUE(lab.awaitRouteAbsent(kStale, 0ms));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {}, 0ms));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeer, kControl, /*isAdvertised=*/true, kTimeout));

  lab.advertisePrefix(kPeer, kLive);
  const auto deadline = std::chrono::steady_clock::now() + kTimeout;
  for (auto now = std::chrono::steady_clock::now(); now < deadline;
       now = std::chrono::steady_clock::now()) {
    const auto live = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(live) << "Missing live route after stale delete";
    EXPECT_EQ("addUnicastRoutes", live->method);
    EXPECT_EQ(kOpenrClient, live->clientId);
    EXPECT_TRUE(live->accepted);
    EXPECT_EQ(live->prefixes, live->acceptedPrefixes);
    for (const auto& route : live->routes) {
      if (*route.dest() == toIpPrefix(kControl)) {
        EXPECT_TRUE(route.nextHops()->empty());
        continue;
      }
      ASSERT_EQ(toIpPrefix(kLive), *route.dest());
      ASSERT_EQ(1, route.nextHops()->size());
      const auto& hop = route.nextHops()->front();
      EXPECT_EQ(kPeerIf, hop.address()->ifName().value_or(""));
      EXPECT_EQ(folly::IPAddress{kPeerHop}, toIPAddress(*hop.address()));
    }
    if (std::ranges::find(live->acceptedPrefixes, kLive) !=
        live->acceptedPrefixes.end()) {
      EXPECT_TRUE(lab.awaitProgrammedRoute(kLive, {kPeer}, 0ms));
      EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {}, 0ms));
      EXPECT_TRUE(lab.awaitRouteAbsent(kStale, 0ms));
      return;
    }
  }
  FAIL() << "Missing live route after stale delete";
}

} // namespace
} // namespace openr::e2e
