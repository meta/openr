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
#include <string_view>
#include <utility>
#include <vector>

#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/testing/TestUtil.h>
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

using Clock = std::chrono::steady_clock;
using OpenrCtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
constexpr auto kTimeout = std::chrono::seconds{20};
constexpr auto kQuietWindow = std::chrono::milliseconds{250};
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr int32_t kLongTtlSeconds = 300;
constexpr int32_t kShortTtlSeconds = 8;
constexpr char kTarget[] = "2001:db8:100::/64";
constexpr char kNewTarget[] = "2001:db8:200::/64";
constexpr char kControl[] = "2001:db8:300::/64";
constexpr char kTag[] = "apply-rib-policy";
constexpr char kInitialCounter[] = "rib-policy-initial";
constexpr char kReplacementCounter[] = "rib-policy-replacement";
constexpr char kExpiringCounter[] = "rib-policy-expiring";

struct PeerPath {
  const char* name;
  const char* area;
  const char* interface;
  const char* localAddress;
  const char* nextHop;
};

constexpr std::array kPaths{
    PeerPath{"alpha", "area-a", "dut-alpha", "fe80::a1", "fe80::a2"},
    PeerPath{"beta", "area-a", "dut-beta", "fe80::b1", "fe80::b2"},
    PeerPath{"gamma", "area-b", "dut-gamma", "fe80::c1", "fe80::c2"},
};

using Weights = std::array<int32_t, kPaths.size()>;
// Zero is an ECMP weight on the wire. Omitted paths use a separate sentinel.
constexpr int32_t kOmit = -1;
constexpr Weights kEcmp{0, 0, 0};
constexpr Weights kInitial{13, 7, 3};
constexpr Weights kReplacement{kOmit, 17, 19};
constexpr Weights kExpiring{23, 29, 31};

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {"area-a", "area-b"};
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_rib_policy() = true;
    config.enable_best_route_selection() = true;
  };
  TopologyBuilder topology{"runtime-rib-policy"};
  topology.realNode("dut", dut);
  for (const auto& path : kPaths) {
    NodeOptions peer;
    peer.areas = {path.area};
    LinkOptions link;
    link.area = path.area;
    link.first.interfaceName = path.interface;
    link.first.addresses = {folly::IPAddress::createNetwork(
        std::string{path.localAddress} + "/64", -1, /*mask=*/false)};
    link.second.addresses = {folly::IPAddress::createNetwork(
        std::string{path.nextHop} + "/64", -1, /*mask=*/false)};
    topology.syntheticNode(path.name, peer).link("dut", path.name, link);
  }
  return topology.build();
}

thrift::RibPolicy
makePolicy(
    int32_t ttlSeconds,
    int32_t neighborWeight,
    int32_t areaWeight,
    int32_t defaultWeight,
    const char* counter) {
  thrift::RibRouteActionWeight weights;
  weights.default_weight() = defaultWeight;
  weights.area_to_weight()->emplace("area-a", areaWeight);
  weights.neighbor_to_weight()->emplace("alpha", neighborWeight);

  thrift::RibPolicyStatement statement;
  statement.name() = "weight-tagged-routes";
  statement.matcher()->tags() = std::vector<std::string>{kTag};
  statement.matcher()->prefixes() = std::vector<thrift::IpPrefix>{
      toIpPrefix(kTarget), toIpPrefix(kNewTarget), toIpPrefix(kControl)};
  statement.counterID() = counter;
  statement.action()->set_weight() = std::move(weights);

  thrift::RibPolicy policy;
  policy.statements()->push_back(std::move(statement));
  policy.ttl_secs() = ttlSeconds;
  return policy;
}

std::vector<thrift::NextHopThrift>
expectedNextHops(const Weights& weights) {
  std::vector<thrift::NextHopThrift> nextHops;
  for (std::size_t i = 0; i < kPaths.size(); ++i) {
    if (weights[i] == kOmit) {
      continue;
    }
    const auto& path = kPaths[i];
    auto& nextHop = nextHops.emplace_back();
    nextHop.address() = toBinaryAddress(folly::IPAddress(path.nextHop));
    nextHop.address()->ifName() = path.interface;
    nextHop.metric() = 1;
    nextHop.cost() = 1;
    nextHop.area() = path.area;
    nextHop.neighborNodeName() = path.name;
    nextHop.weight() = weights[i];
  }
  return nextHops;
}

void
expectRoute(
    const thrift::UnicastRoute& route,
    const Weights& weights,
    const char* counter) {
  const auto expectedCounter =
      counter == nullptr ? std::nullopt : std::optional<std::string>{counter};
  EXPECT_EQ(expectedCounter, route.counterID().to_optional());
  EXPECT_THAT(
      *route.nextHops(),
      testing::UnorderedElementsAreArray(expectedNextHops(weights)));
}

class RibPolicyE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    FLAGS_rib_policy_file = (policyDir_.path() / "rib-policy.json").string();
    lab_.startFibServiceObservation();
    lab_.start();
    for (const auto& path : kPaths) {
      ASSERT_TRUE(lab_.awaitAdjacency(path.name, /*isUp=*/true, kTimeout))
          << path.name;
    }
    ASSERT_NO_FATAL_FAILURE(awaitInitialFibSync());
    auto socket = folly::AsyncSocket::newSocket(
        &controlEventBase_, "::1", lab_.controlPort(), 5000);
    control_ = std::make_unique<OpenrCtrlClient>(
        apache::thrift::RocketClientChannel::newChannel(std::move(socket)));
  }

  void
  setPolicy(const thrift::RibPolicy& policy) {
    apache::thrift::RpcOptions options;
    options.setTimeout(kTimeout);
    control_->sync_setRibPolicy(options, policy);
  }

  void
  clearPolicy() {
    apache::thrift::RpcOptions options;
    options.setTimeout(kTimeout);
    control_->sync_clearRibPolicy(options);
  }

  void
  addOrigins(
      const char* prefix,
      bool tagged,
      const Weights& finalWeights,
      const char* counter = nullptr) {
    Weights weights{kOmit, kOmit, kOmit};
    for (std::size_t i = 0; i < kPaths.size(); ++i) {
      PrefixOptions options;
      options.area = kPaths[i].area;
      if (tagged) {
        options.tags = {kTag};
      }
      lab_.advertisePrefix(kPaths[i].name, prefix, std::move(options));
      weights[i] = finalWeights[i];
      // Wait for each write before adding the next origin. Each step has one
      // exact expected payload, regardless of queue scheduling.
      ASSERT_NO_FATAL_FAILURE(expectWrites({prefix}, weights, counter));
    }
  }

  void
  expectWrites(
      std::vector<std::string_view> pending,
      const Weights& weights,
      const char* counter = nullptr) {
    const auto deadline = Clock::now() + kTimeout;
    while (!pending.empty()) {
      const auto call = awaitCallBefore(deadline);
      ASSERT_TRUE(call) << "Missing FibService add for " << pending.front();
      ASSERT_NO_FATAL_FAILURE(checkCall(*call));
      for (const auto& route : call->routes) {
        const auto prefix =
            folly::IPAddress::networkToString(toIPNetwork(*route.dest()));
        const auto it = std::find(pending.begin(), pending.end(), prefix);
        if (it != pending.end()) {
          SCOPED_TRACE(prefix);
          expectRoute(route, weights, counter);
          pending.erase(it);
        } else if (prefix == kControl) {
          SCOPED_TRACE(kControl);
          expectRoute(route, kEcmp, nullptr);
        }
      }
    }
  }

  void
  expectControlUnchanged() {
    const auto deadline = Clock::now() + kQuietWindow;
    while (const auto call = awaitCallBefore(deadline)) {
      ASSERT_NO_FATAL_FAILURE(checkCall(*call));
      for (const auto& route : call->routes) {
        if (*route.dest() == toIpPrefix(kControl)) {
          expectRoute(route, kEcmp, nullptr);
        }
      }
    }
    EXPECT_TRUE(lab_.awaitProgrammedRoute(
        kControl, {"alpha", "beta", "gamma"}, kTimeout));
  }

 private:
  std::optional<OpenrE2eLab::FibServiceCall>
  awaitCallBefore(Clock::time_point deadline) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= std::chrono::milliseconds::zero()) {
      return std::nullopt;
    }
    return lab_.awaitFibServiceCall(remaining);
  }

  void
  awaitInitialFibSync() {
    const auto deadline = Clock::now() + kTimeout;
    while (const auto call = awaitCallBefore(deadline)) {
      if (call->method == "syncFib") {
        ASSERT_EQ(kFibClient, call->clientId);
        ASSERT_TRUE(call->accepted);
        return;
      }
    }
    FAIL() << "Missing initial FibService sync";
  }

  void
  checkCall(const OpenrE2eLab::FibServiceCall& call) {
    ASSERT_EQ(kFibClient, call.clientId);
    ASSERT_TRUE(call.accepted) << call.method;
    if (call.method == "deleteUnicastRoutes") {
      EXPECT_THAT(call.prefixes, testing::Not(testing::Contains(kTarget)));
      EXPECT_THAT(call.prefixes, testing::Not(testing::Contains(kNewTarget)));
      EXPECT_THAT(call.prefixes, testing::Not(testing::Contains(kControl)));
    } else {
      ASSERT_EQ("addUnicastRoutes", call.method);
    }
  }

  gflags::FlagSaver flagSaver_;
  folly::test::TemporaryDirectory policyDir_;
  OpenrE2eLab lab_{makeTopology()};
  folly::EventBase controlEventBase_;
  std::unique_ptr<OpenrCtrlClient> control_;
};

TEST_F(RibPolicyE2ETest, LivePolicyReweightsAndRestoresTaggedRoutes) {
  ASSERT_NO_FATAL_FAILURE(addOrigins(kTarget, /*tagged=*/true, kEcmp));
  ASSERT_NO_FATAL_FAILURE(addOrigins(kControl, /*tagged=*/false, kEcmp));

  // Alpha matches the neighbor and area rules. Beta matches the area rule.
  // Gamma uses the default rule. The untagged control matches only the CIDR.
  ASSERT_NO_THROW(
      setPolicy(makePolicy(kLongTtlSeconds, 13, 7, 3, kInitialCounter)));
  ASSERT_NO_FATAL_FAILURE(expectWrites({kTarget}, kInitial, kInitialCounter));
  ASSERT_NO_FATAL_FAILURE(
      addOrigins(kNewTarget, /*tagged=*/true, kInitial, kInitialCounter));

  ASSERT_NO_THROW(
      setPolicy(makePolicy(kLongTtlSeconds, 0, 17, 19, kReplacementCounter)));
  ASSERT_NO_FATAL_FAILURE(
      expectWrites({kTarget, kNewTarget}, kReplacement, kReplacementCounter));
  ASSERT_NO_THROW(clearPolicy());
  ASSERT_NO_FATAL_FAILURE(expectWrites({kTarget, kNewTarget}, kEcmp));
  ASSERT_NO_FATAL_FAILURE(expectControlUnchanged());

  ASSERT_NO_THROW(
      setPolicy(makePolicy(kShortTtlSeconds, 23, 29, 31, kExpiringCounter)));
  ASSERT_NO_FATAL_FAILURE(
      expectWrites({kTarget, kNewTarget}, kExpiring, kExpiringCounter));
  // No peer update or control RPC triggers restoration after the TTL expires.
  ASSERT_NO_FATAL_FAILURE(expectWrites({kTarget, kNewTarget}, kEcmp));
  ASSERT_NO_FATAL_FAILURE(expectControlUnchanged());
}

} // namespace
} // namespace openr::e2e
