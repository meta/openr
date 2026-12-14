/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/testing/TestUtil.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>

#include <openr/common/Flags.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using FibCall = OpenrE2eLab::FibServiceCall;
using Weights = std::array<std::int32_t, 2>;
constexpr auto kTimeout = 20s;
constexpr auto kRpcTimeout = 5s;
constexpr auto kOpenrClient =
    static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kArea[] = "0";
constexpr char kTarget[] = "2001:db8:81::/64";
constexpr char kControl[] = "2001:db8:82::/64";
constexpr char kFirstMarker[] = "2001:db8:83::/64";
constexpr char kSecondMarker[] = "2001:db8:84::/64";
constexpr char kThirdMarker[] = "2001:db8:85::/64";
constexpr char kTag[] = "policy-target";
constexpr char kZeroCounter[] = "zero-action";
constexpr char kWinnerCounter[] = "fallback-winner";
constexpr Weights kEcmp{0, 0};
constexpr Weights kFallback{13, 7};

struct Peer {
  const char* name;
  const char* interface;
  const char* localAddress;
  const char* nextHop;
};
constexpr std::array kPeers{
    Peer{"alpha", "dut-alpha", "fe80::a1/64", "fe80::a2"},
    Peer{"beta", "dut-beta", "fe80::b1/64", "fe80::b2"},
};

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kArea};
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_rib_policy() = true;
    config.enable_best_route_selection() = true;
  };
  TopologyBuilder topology{"rib-policy-fallthrough"};
  topology.realNode("dut", dut);
  for (const auto& peer : kPeers) {
    LinkOptions link;
    link.area = kArea;
    link.first.interfaceName = peer.interface;
    link.first.addresses = {
        folly::IPAddress::createNetwork(peer.localAddress, -1, /*mask=*/false)};
    link.second.addresses = {folly::IPAddress::createNetwork(
        std::string{peer.nextHop} + "/64", -1, /*mask=*/false)};
    topology.syntheticNode(peer.name).link("dut", peer.name, link);
  }
  return topology.build();
}

thrift::RibPolicyStatement
statement(
    const char* name,
    const char* tag,
    const Weights& weights,
    const char* counter) {
  thrift::RibRouteActionWeight action;
  action.default_weight() = weights[1];
  action.neighbor_to_weight()->emplace(kPeers[0].name, weights[0]);
  thrift::RibPolicyStatement result;
  result.name() = name;
  result.matcher()->prefixes() = std::vector{toIpPrefix(kTarget)};
  if (tag) {
    result.matcher()->tags() = std::vector<std::string>{tag};
  }
  result.action()->set_weight() = std::move(action);
  result.counterID() = counter;
  return result;
}

thrift::RibPolicy
policy(std::vector<thrift::RibPolicyStatement> statements) {
  thrift::RibPolicy result;
  result.ttl_secs() = 300;
  result.statements() = std::move(statements);
  return result;
}

struct RouteExpectation {
  const char* prefix;
  Weights weights;
  std::size_t pathCount;
  std::optional<std::string> counter{std::nullopt};
};

std::vector<thrift::NextHopThrift>
expectedNextHops(const RouteExpectation& expected) {
  std::vector<thrift::NextHopThrift> result;
  for (std::size_t i = 0; i < expected.pathCount; ++i) {
    const auto& peer = kPeers[i];
    auto& hop = result.emplace_back();
    hop.address() = toBinaryAddress(folly::IPAddress{peer.nextHop});
    hop.address()->ifName() = peer.interface;
    hop.area() = kArea;
    hop.neighborNodeName() = peer.name;
    hop.metric() = 1;
    hop.cost() = 1;
    hop.weight() = expected.weights[i];
  }
  return result;
}

void
expectWireRoute(
    const thrift::UnicastRoute& actual, const RouteExpectation& expected) {
  EXPECT_EQ(toIpPrefix(expected.prefix), *actual.dest());
  EXPECT_EQ(expected.counter, actual.counterID().to_optional());
  EXPECT_THAT(
      *actual.nextHops(),
      testing::UnorderedElementsAreArray(expectedNextHops(expected)));
}

class RibPolicyFallthroughE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    FLAGS_rib_policy_file = (policyDir_.path() / "rib-policy.json").string();
    lab_.startFibServiceObservation();
    lab_.start();
    const auto initial = lab_.awaitFibServiceCall(kTimeout);
    ASSERT_TRUE(initial);
    ASSERT_EQ("syncFib", initial->method);
    ASSERT_EQ(kOpenrClient, initial->clientId);
    ASSERT_TRUE(initial->accepted);
    ASSERT_TRUE(initial->routes.empty());
    for (const auto& peer : kPeers) {
      ASSERT_TRUE(lab_.awaitAdjacency(peer.name, /*isUp=*/true, kTimeout));
    }

    auto socket = folly::AsyncSocket::newSocket(
        &eventBase_, "::1", lab_.controlPort(), 5000);
    ctrl_ = std::make_unique<CtrlClient>(
        apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
    ASSERT_NO_FATAL_FAILURE(advertiseBaseline(kTarget));
    ASSERT_NO_FATAL_FAILURE(advertiseBaseline(kControl));
  }

  void
  setPolicy(const thrift::RibPolicy& value) {
    apache::thrift::RpcOptions options;
    options.setTimeout(kRpcTimeout);
    ctrl_->sync_setRibPolicy(options, value);
  }

  void
  clearPolicy() {
    apache::thrift::RpcOptions options;
    options.setTimeout(kRpcTimeout);
    ctrl_->sync_clearRibPolicy(options);
  }

  void
  expectPolicyPhase(
      const char* marker, const std::optional<RouteExpectation>& target) {
    /* The policy RPC returns after Decision queues its rebuild delta. */
    lab_.advertisePrefix(kPeers[0].name, marker);
    bool sawTarget = false;
    bool sawMarker = false;
    const auto deadline = Clock::now() + kTimeout;
    for (auto now = Clock::now(); !sawMarker && now < deadline;
         now = Clock::now()) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
      const auto call = lab_.awaitFibServiceCall(remaining);
      ASSERT_TRUE(call) << "FibService did not receive marker " << marker;
      ASSERT_NO_FATAL_FAILURE(expectAcceptedAdd(*call));
      for (const auto& route : call->routes) {
        if (*route.dest() == toIpPrefix(marker)) {
          ASSERT_FALSE(sawMarker);
          expectWireRoute(route, {marker, kEcmp, 1});
          sawMarker = true;
          continue;
        }
        ASSERT_EQ(toIpPrefix(kTarget), *route.dest())
            << "Unexpected FibService update during policy phase";
        ASSERT_TRUE(target) << "Equivalent policy emitted a target write";
        ASSERT_FALSE(sawTarget) << "Duplicate target write";
        expectWireRoute(route, *target);
        sawTarget = true;
      }
    }
    ASSERT_TRUE(sawMarker);
    EXPECT_EQ(target.has_value(), sawTarget);
    expectBaselineInstalled(kTarget);
    expectBaselineInstalled(kControl);
  }

 private:
  void
  advertiseBaseline(const char* prefix) {
    for (std::size_t i = 0; i < kPeers.size(); ++i) {
      PrefixOptions options;
      options.tags = {kTag};
      lab_.advertisePrefix(kPeers[i].name, prefix, std::move(options));
      const auto call = lab_.awaitFibServiceCall(kTimeout);
      ASSERT_TRUE(call) << "FibService did not receive baseline " << prefix;
      ASSERT_NO_FATAL_FAILURE(expectAcceptedAdd(*call));
      ASSERT_EQ(std::vector<std::string>{prefix}, call->acceptedPrefixes);
      expectWireRoute(call->routes.front(), {prefix, kEcmp, i + 1});
    }
    expectBaselineInstalled(prefix);
  }

  static void
  expectAcceptedAdd(const FibCall& call) {
    ASSERT_EQ(kOpenrClient, call.clientId);
    ASSERT_EQ("addUnicastRoutes", call.method);
    ASSERT_TRUE(call.accepted);
    ASSERT_EQ(call.prefixes, call.acceptedPrefixes);
    ASSERT_FALSE(call.routes.empty());
  }

  void
  expectBaselineInstalled(const char* prefix) {
    EXPECT_TRUE(lab_.awaitProgrammedRoute(
        prefix, {kPeers[0].name, kPeers[1].name}, 0ms))
        << prefix;
  }

  gflags::FlagSaver flagSaver_;
  folly::test::TemporaryDirectory policyDir_;
  OpenrE2eLab lab_{makeTopology()};
  folly::EventBase eventBase_;
  std::unique_ptr<CtrlClient> ctrl_;
};

TEST_F(RibPolicyFallthroughE2ETest, AllZeroPreservesEcmpAndSetsCounter) {
  const auto allZero =
      policy({statement("all-zero", kTag, {0, 0}, kZeroCounter)});
  ASSERT_NO_THROW(setPolicy(allZero));
  ASSERT_NO_FATAL_FAILURE(expectPolicyPhase(
      kFirstMarker, RouteExpectation{kTarget, kEcmp, 2, kZeroCounter}));

  ASSERT_NO_THROW(setPolicy(allZero));
  ASSERT_NO_FATAL_FAILURE(expectPolicyPhase(kSecondMarker, std::nullopt));

  ASSERT_NO_THROW(clearPolicy());
  ASSERT_NO_FATAL_FAILURE(
      expectPolicyPhase(kThirdMarker, RouteExpectation{kTarget, kEcmp, 2}));
}

TEST_F(
    RibPolicyFallthroughE2ETest, AllZeroFallsThroughToFirstSuccessfulAction) {
  const auto fallthrough = policy({
      statement("matched-prefix-only", "wrong-tag", {31, 37}, "wrong-match"),
      statement("all-zero", kTag, {0, 0}, kZeroCounter),
      statement("winning-prefix-match", nullptr, kFallback, kWinnerCounter),
      statement("unused-later-match", kTag, {41, 43}, "wrong-later"),
  });
  ASSERT_NO_THROW(setPolicy(fallthrough));
  ASSERT_NO_FATAL_FAILURE(expectPolicyPhase(
      kFirstMarker, RouteExpectation{kTarget, kFallback, 2, kWinnerCounter}));

  ASSERT_NO_THROW(clearPolicy());
  ASSERT_NO_FATAL_FAILURE(
      expectPolicyPhase(kSecondMarker, RouteExpectation{kTarget, kEcmp, 2}));
}

} // namespace
} // namespace openr::e2e
