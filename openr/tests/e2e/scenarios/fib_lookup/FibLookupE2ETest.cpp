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
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr std::chrono::seconds kConvergence{20};
constexpr auto kRpcTimeoutMs = 5000;
constexpr char kV6Cover[] = "2001:db8:10::/48";
constexpr char kV6Specific[] = "2001:db8:10:1::/64";
constexpr char kV6Control[] = "2001:db8:20::/48";
constexpr char kV4Cover[] = "192.0.2.0/24";
constexpr char kV4Specific[] = "192.0.2.128/25";
constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kAlphaIf[] = "to-alpha";
constexpr char kBetaIf[] = "to-beta";
constexpr char kAlphaHop[] = "fe80::a2";
constexpr char kBetaHop[] = "fe80::b2";

LinkOptions
linkTo(const char* ifName, const char* local, const char* remote) {
  LinkOptions link;
  link.first.interfaceName = ifName;
  link.first.addresses = {
      folly::IPAddress::createNetwork(local, -1, /*mask=*/false)};
  link.second.addresses = {
      folly::IPAddress::createNetwork(remote, -1, /*mask=*/false)};
  return link;
}

Topology
makeTopology(bool v4OverV6) {
  NodeOptions router;
  router.customizeConfig = [v4OverV6](thrift::OpenrConfig& config) {
    config.enable_v4() = v4OverV6;
    config.v4_over_v6_nexthop() = v4OverV6;
  };
  return TopologyBuilder{"fib-route-lookup"}
      .realNode("dut", router)
      .syntheticNode(kAlpha)
      .syntheticNode(kBeta)
      .link("dut", kAlpha, linkTo(kAlphaIf, "fe80::a1/64", "fe80::a2/64"))
      .link("dut", kBeta, linkTo(kBetaIf, "fe80::b1/64", "fe80::b2/64"))
      .build();
}

class FibQueries final {
 public:
  explicit FibQueries(uint16_t port) {
    auto socket =
        folly::AsyncSocket::newSocket(&evb_, "::1", port, kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    client_ = std::make_unique<Client>(std::move(channel));
  }

  std::vector<thrift::UnicastRoute>
  lookup(const std::vector<std::string>& inputs) {
    std::vector<thrift::UnicastRoute> routes;
    client_->sync_getUnicastRoutesFiltered(routes, inputs);
    return routes;
  }

  std::vector<thrift::UnicastRoute>
  all() {
    std::vector<thrift::UnicastRoute> routes;
    client_->sync_getUnicastRoutes(routes);
    return routes;
  }

  std::vector<thrift::ReceivedRouteDetail>
  received(const char* cidr) {
    thrift::ReceivedRouteFilter filter;
    filter.prefixes() = {toIpPrefix(folly::IPAddress::createNetwork(cidr))};
    std::vector<thrift::ReceivedRouteDetail> routes;
    client_->sync_getReceivedRoutesFiltered(routes, filter);
    return routes;
  }

 private:
  using Client = apache::thrift::Client<thrift::OpenrCtrl>;
  folly::EventBase evb_;
  std::unique_ptr<Client> client_;
};

struct ExpectedRoute {
  const char* prefix;
  const char* interface;
  const char* address;
};
constexpr ExpectedRoute kCoverViaAlpha{kV6Cover, kAlphaIf, kAlphaHop};
constexpr ExpectedRoute kSpecificViaBeta{kV6Specific, kBetaIf, kBetaHop};
constexpr ExpectedRoute kControlViaBeta{kV6Control, kBetaIf, kBetaHop};
constexpr ExpectedRoute kV4CoverViaAlpha{kV4Cover, kAlphaIf, kAlphaHop};
constexpr ExpectedRoute kV4SpecificViaBeta{kV4Specific, kBetaIf, kBetaHop};

void
expectRoutes(
    const std::vector<thrift::UnicastRoute>& routes,
    const std::vector<ExpectedRoute>& expected) {
  ASSERT_EQ(expected.size(), routes.size());
  for (const auto& e : expected) {
    SCOPED_TRACE(e.prefix);
    const auto prefix = folly::IPAddress::createNetwork(e.prefix);
    const auto route = std::ranges::find_if(routes, [&](const auto& item) {
      return toIPNetwork(*item.dest()) == prefix;
    });
    ASSERT_NE(routes.end(), route);
    ASSERT_EQ(1, route->nextHops()->size());
    const auto& address = *route->nextHops()->front().address();
    EXPECT_EQ(e.interface, address.ifName().value_or(""));
    EXPECT_EQ(folly::IPAddress{e.address}, toIPAddress(address));
  }
}

class FibLookupE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    ASSERT_TRUE(lab_.awaitAdjacency(kAlpha, /*isUp=*/true, kConvergence));
    ASSERT_TRUE(lab_.awaitAdjacency(kBeta, /*isUp=*/true, kConvergence));
    lab_.advertisePrefix(kAlpha, kV6Cover);
    lab_.advertisePrefix(kBeta, kV6Specific);
    lab_.advertisePrefix(kBeta, kV6Control);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kV6Cover, {kAlpha}, kConvergence));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kV6Specific, {kBeta}, kConvergence));
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kV6Control, {kBeta}, kConvergence));
  }

  OpenrE2eLab lab_{makeTopology(/*v4OverV6=*/false)};
};

TEST_F(FibLookupE2ETest, HostAndPrefixSelectLongestCoveringRoute) {
  FibQueries fib{lab_.controlPort()};

  expectRoutes(fib.lookup({"2001:db8:10:1::a"}), {kSpecificViaBeta});
  expectRoutes(fib.lookup({kV6Specific}), {kSpecificViaBeta});
  expectRoutes(fib.lookup({"2001:db8:10:1::a/56"}), {kCoverViaAlpha});
  expectRoutes(fib.lookup({"2001:db8:10:2::a"}), {kCoverViaAlpha});
  EXPECT_TRUE(fib.lookup({"2001:db8:10::/40", "2001:db8:ffff::a"}).empty());
}

TEST_F(FibLookupE2ETest, DuplicateAndUnmatchedInputsDoNotChangeResult) {
  FibQueries fib{lab_.controlPort()};
  const std::vector<ExpectedRoute> selected{kSpecificViaBeta, kCoverViaAlpha};
  std::vector<std::string> queries{
      "2001:db8:10:1::1",
      "2001:db8:10:1::2",
      "2001:db8:10:1::/56",
      "2001:db8:ffff::1",
      "2001:db8:10:2::/64"};
  expectRoutes(fib.lookup(queries), selected);
  std::ranges::reverse(queries);
  expectRoutes(fib.lookup(queries), selected);

  const std::vector<ExpectedRoute> all{
      kCoverViaAlpha, kSpecificViaBeta, kControlViaBeta};
  expectRoutes(fib.lookup({}), all);
  expectRoutes(fib.all(), all);
}

TEST_F(FibLookupE2ETest, LookupRetainsAllNextHopsForOneMatchedRoute) {
  FibQueries fib{lab_.controlPort()};
  const std::vector<std::string> hosts{"2001:db8:10:1::1", "2001:db8:10:1::2"};

  lab_.advertisePrefix(kAlpha, kV6Specific);
  ASSERT_TRUE(
      lab_.awaitProgrammedRoute(kV6Specific, {kAlpha, kBeta}, kConvergence));
  const auto routes = fib.lookup(hosts);
  ASSERT_EQ(1, routes.size());
  EXPECT_EQ(
      folly::IPAddress::createNetwork(kV6Specific),
      toIPNetwork(*routes.front().dest()));
  using NextHop = std::pair<std::string, std::string>;
  std::set<NextHop> actual;
  for (const auto& hop : *routes.front().nextHops()) {
    actual.emplace(
        hop.address()->ifName().value_or(""),
        toIPAddress(*hop.address()).str());
  }
  EXPECT_EQ(
      (std::set<NextHop>{{kAlphaIf, kAlphaHop}, {kBetaIf, kBetaHop}}), actual);
  EXPECT_EQ(2, routes.front().nextHops()->size());

  lab_.withdrawPrefix(kAlpha, kV6Specific);
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kV6Specific, {kBeta}, kConvergence));
  expectRoutes(fib.lookup(hosts), {kSpecificViaBeta});
  expectRoutes(fib.lookup({kV6Control}), {kControlViaBeta});
}

TEST_F(FibLookupE2ETest, InvalidLookupIsEmptyAndDoesNotAffectNextRequest) {
  FibQueries fib{lab_.controlPort()};
  EXPECT_TRUE(fib.lookup({"not-a-prefix", kV6Specific}).empty());
  EXPECT_TRUE(fib.lookup({kV6Specific, "2001:db8::/129", kV6Cover}).empty());
  EXPECT_TRUE(fib.lookup({kV6Cover, kV6Specific, "not-a-prefix"}).empty());
  expectRoutes(
      fib.lookup({kV6Specific, kV6Cover}), {kSpecificViaBeta, kCoverViaAlpha});
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kV6Specific, {kBeta}, kConvergence));
}

TEST_F(FibLookupE2ETest, WithdrawalFallsBackAndReannouncementUsesNewNextHop) {
  FibQueries fib{lab_.controlPort()};
  const std::vector<std::string> query{"2001:db8:10:1::b", "2001:db8:20::b"};
  expectRoutes(fib.lookup(query), {kSpecificViaBeta, kControlViaBeta});

  lab_.startFibServiceObservation();
  lab_.withdrawPrefix(kBeta, kV6Specific);
  const auto removal = lab_.awaitFibServiceCall(kConvergence);
  ASSERT_TRUE(removal);
  EXPECT_EQ("deleteUnicastRoutes", removal->method);
  EXPECT_TRUE(removal->accepted);
  EXPECT_EQ(std::vector<std::string>{kV6Specific}, removal->prefixes);
  ASSERT_TRUE(lab_.awaitRouteAbsent(kV6Specific, kConvergence));
  expectRoutes(fib.lookup(query), {kCoverViaAlpha, kControlViaBeta});

  lab_.advertisePrefix(kAlpha, kV6Specific);
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kV6Specific, {kAlpha}, kConvergence));
  const ExpectedRoute specificViaAlpha{kV6Specific, kAlphaIf, kAlphaHop};
  expectRoutes(fib.lookup(query), {specificViaAlpha, kControlViaBeta});
}

TEST_F(FibLookupE2ETest, Ipv4PrefixCanBeReceivedWithoutBeingProgrammed) {
  FibQueries fib{lab_.controlPort()};
  constexpr char kFence[] = "2001:db8:21::/48";
  lab_.advertisePrefix(kAlpha, kV4Cover);
  lab_.advertisePrefix(kAlpha, kFence);
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kFence, {kAlpha}, kConvergence));
  const auto received = fib.received(kV4Cover);
  ASSERT_EQ(1, received.size());
  EXPECT_EQ(
      toIpPrefix(folly::IPAddress::createNetwork(kV4Cover)),
      *received.front().prefix());
  EXPECT_TRUE(lab_.awaitRouteAbsent(kV4Cover, std::chrono::milliseconds{0}));
  EXPECT_TRUE(fib.lookup({"192.0.2.1"}).empty());
  expectRoutes(fib.lookup({kV6Specific}), {kSpecificViaBeta});
}

TEST(FibDualFamilyLookupE2ETest, Ipv4AndIpv6UseIndependentLongestMatches) {
  OpenrE2eLab lab{makeTopology(/*v4OverV6=*/true)};
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kAlpha, /*isUp=*/true, kConvergence));
  ASSERT_TRUE(lab.awaitAdjacency(kBeta, /*isUp=*/true, kConvergence));
  lab.advertisePrefix(kAlpha, kV4Cover);
  lab.advertisePrefix(kBeta, kV4Specific);
  lab.advertisePrefix(kAlpha, kV6Cover);
  lab.advertisePrefix(kBeta, kV6Specific);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kV4Cover, {kAlpha}, kConvergence));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kV4Specific, {kBeta}, kConvergence));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kV6Specific, {kBeta}, kConvergence));

  FibQueries fib{lab.controlPort()};
  expectRoutes(
      fib.lookup({"192.0.2.129", "192.0.2.200/24", "2001:db8:10:1::1"}),
      {kV4SpecificViaBeta, kV4CoverViaAlpha, kSpecificViaBeta});
  expectRoutes(
      fib.lookup({"192.0.2.0/25", "2001:db8:10:1::/56", "203.0.113.1"}),
      {kV4CoverViaAlpha, kCoverViaAlpha});
  lab.withdrawPrefix(kBeta, kV4Specific);
  ASSERT_TRUE(lab.awaitRouteAbsent(kV4Specific, kConvergence));
  expectRoutes(
      fib.lookup({"192.0.2.129", "2001:db8:10:1::1"}),
      {kV4CoverViaAlpha, kSpecificViaBeta});
  EXPECT_TRUE(lab.awaitProgrammedRoute(kV6Specific, {kBeta}, kConvergence));
}

} // namespace
} // namespace openr::e2e
