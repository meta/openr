/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <poll.h>
#include <sys/inotify.h>
#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/File.h>
#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/testing/TestUtil.h>
#include <gflags/gflags.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Flags.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>
#include <openr/tests/e2e/TopologyTypes.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using apache::thrift::SimpleJSONSerializer;
using Clock = std::chrono::steady_clock;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = 20s;
constexpr auto kPolicyTtl = 12s;
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kArea[] = "0";
constexpr char kDut[] = "dut";
constexpr char kTarget[] = "2001:db8:100::/64";
constexpr char kControl[] = "2001:db8:200::/64";
constexpr char kTag[] = "persist-policy";
constexpr char kCounter[] = "restored-routes";

struct Path {
  const char* peer;
  const char* interface;
  const char* localCidr;
  const char* peerCidr;
  const char* nextHop;
};
constexpr std::array kPaths{
    Path{"alpha", "dut-alpha", "fe80::a1/64", "fe80::a2/64", "fe80::a2"},
    Path{"beta", "dut-beta", "fe80::b1/64", "fe80::b2/64", "fe80::b2"}};
using Weights = std::array<std::int32_t, kPaths.size()>;
constexpr Weights kWeighted{3, 1};
constexpr Weights kEcmp{0, 0};

Topology
makeTopology() {
  NodeOptions dut;
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_rib_policy() = true;
    config.enable_best_route_selection() = true;
    config.decision_config()->save_rib_policy_min_ms() = 10;
    config.decision_config()->save_rib_policy_max_ms() = 50;
  };
  TopologyBuilder topology{"rib-policy-persistence"};
  topology.realNode(kDut, dut);
  for (const auto& path : kPaths) {
    LinkOptions link;
    link.first.interfaceName = path.interface;
    link.first.addresses = {
        folly::IPAddress::createNetwork(path.localCidr, -1, /*mask=*/false)};
    link.second.addresses = {
        folly::IPAddress::createNetwork(path.peerCidr, -1, /*mask=*/false)};
    PrefixOptions tagged;
    tagged.tags = {kTag};
    topology.syntheticNode(path.peer)
        .link(kDut, path.peer, link)
        .prefix(path.peer, kTarget, std::move(tagged))
        .prefix(path.peer, kControl);
  }
  return topology.build();
}

thrift::RibPolicy
makePolicy() {
  thrift::RibRouteActionWeight weights;
  for (std::size_t i = 0; i < kPaths.size(); ++i) {
    weights.neighbor_to_weight()->emplace(kPaths[i].peer, kWeighted[i]);
  }
  thrift::RibPolicyStatement statement;
  statement.name() = "weight-tagged";
  statement.matcher()->tags() = std::vector<std::string>{kTag};
  statement.action()->set_weight() = std::move(weights);
  statement.counterID() = kCounter;
  thrift::RibPolicy policy;
  policy.statements()->push_back(std::move(statement));
  policy.ttl_secs() = kPolicyTtl.count();
  return policy;
}

Ctrl
connect(folly::EventBase& evb, std::uint16_t port) {
  constexpr auto kRpcTimeoutMs = 5000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return Ctrl{std::move(channel)};
}

std::int64_t
unixSeconds() {
  return std::chrono::duration_cast<std::chrono::seconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

void
expectRoute(
    const thrift::UnicastRoute& route,
    const Weights& weights,
    const std::optional<std::string>& counter) {
  std::array<thrift::NextHopThrift, kPaths.size()> expected;
  for (std::size_t i = 0; i < kPaths.size(); ++i) {
    const auto& path = kPaths[i];
    auto& hop = expected[i];
    hop.address() = toBinaryAddress(folly::IPAddress(path.nextHop));
    hop.address()->ifName() = path.interface;
    hop.metric() = 1;
    hop.cost() = 1;
    hop.area() = kArea;
    hop.neighborNodeName() = path.peer;
    hop.weight() = weights[i];
  }
  EXPECT_FALSE(route.adminDistance().has_value());
  EXPECT_EQ(counter, route.counterID().to_optional());
  EXPECT_THAT(*route.nextHops(), testing::UnorderedElementsAreArray(expected));
}

void
expectAccepted(const FibCall& call) {
  EXPECT_EQ(kFibClient, call.clientId);
  EXPECT_TRUE(call.accepted) << call.method;
  EXPECT_EQ(call.prefixes, call.acceptedPrefixes);
  EXPECT_TRUE(call.failedAddPrefixes.empty());
  EXPECT_TRUE(call.failedDeletePrefixes.empty());
}

void
expectFirstSync(
    OpenrE2eLab& lab,
    const Weights& targetWeights,
    const std::optional<std::string>& targetCounter = std::nullopt) {
  const auto call = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(call) << "Missing first FibService sync";
  ASSERT_EQ("syncFib", call->method);
  expectAccepted(*call);
  ASSERT_THAT(call->prefixes, testing::UnorderedElementsAre(kTarget, kControl));
  ASSERT_EQ(2, call->routes.size());
  for (const auto& route : call->routes) {
    if (*route.dest() == toIpPrefix(kTarget)) {
      SCOPED_TRACE(kTarget);
      expectRoute(route, targetWeights, targetCounter);
    } else {
      SCOPED_TRACE(kControl);
      EXPECT_EQ(toIpPrefix(kControl), *route.dest());
      expectRoute(route, kEcmp, std::nullopt);
    }
  }
}

void
expectTargetUpdate(
    OpenrE2eLab& lab,
    const Weights& weights,
    const std::optional<std::string>& counter = std::nullopt) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call) {
      break;
    }
    EXPECT_THAT(call->prefixes, testing::Not(testing::Contains(kControl)));
    if (std::ranges::find(call->prefixes, kTarget) == call->prefixes.end()) {
      continue;
    }
    ASSERT_EQ("addUnicastRoutes", call->method);
    expectAccepted(*call);
    ASSERT_EQ(std::vector<std::string>{kTarget}, call->prefixes);
    ASSERT_EQ(1, call->routes.size());
    EXPECT_EQ(toIpPrefix(kTarget), *call->routes.front().dest());
    expectRoute(call->routes.front(), weights, counter);
    return;
  }
  FAIL() << "FibService did not receive the target route update";
}

class RibPolicyPersistenceE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    FLAGS_rib_policy_file = (policyDir_.path() / "rib-policy").string();
  }

  gflags::FlagSaver flagSaver_;
  folly::test::TemporaryDirectory policyDir_;
};

TEST_F(RibPolicyPersistenceE2ETest, RestoresActivePolicyOnFirstSyncAndExpires) {
  const auto policy = makePolicy();
  {
    OpenrE2eLab lab{makeTopology()};
    lab.startFibServiceObservation();
    lab.start();
    ASSERT_NO_FATAL_FAILURE(expectFirstSync(lab, kEcmp));

    const int fd = inotify_init1(IN_CLOEXEC);
    ASSERT_GE(fd, 0);
    const folly::File watch{fd, /*ownsFd=*/true};
    ASSERT_GE(
        inotify_add_watch(
            watch.fd(), policyDir_.path().c_str(), IN_CLOSE_WRITE),
        0);
    folly::EventBase evb;
    auto ctrl = connect(evb, lab.controlPort());
    ASSERT_NO_THROW(ctrl.sync_setRibPolicy(policy));
    thrift::RibPolicy live;
    ASSERT_NO_THROW(ctrl.sync_getRibPolicy(live));
    EXPECT_EQ(*policy.statements(), *live.statements());
    EXPECT_GT(*live.ttl_secs(), 0);
    ASSERT_NO_FATAL_FAILURE(expectTargetUpdate(lab, kWeighted, kCounter));

    // The isolated directory contains only the policy file written by Decision.
    pollfd event{.fd = watch.fd(), .events = POLLIN, .revents = 0};
    ASSERT_EQ(1, poll(&event, 1, std::chrono::milliseconds{kTimeout}.count()));
    ASSERT_TRUE(event.revents & POLLIN);
    std::ifstream file{FLAGS_rib_policy_file};
    std::int64_t storedAt{0}, ttlMs{0};
    std::string json;
    ASSERT_TRUE(std::getline(file >> storedAt >> ttlMs >> std::ws, json));
    const auto saved =
        SimpleJSONSerializer::deserialize<thrift::RibPolicy>(json);
    ASSERT_EQ(*policy.statements(), *saved.statements());
    ASSERT_GT(storedAt + ttlMs / 1000, unixSeconds());
  }

  OpenrE2eLab restarted{makeTopology()};
  restarted.startFibServiceObservation();
  restarted.start();
  ASSERT_NO_FATAL_FAILURE(expectFirstSync(restarted, kWeighted, kCounter));
  // No peer mutation or control RPC drives this transition.
  ASSERT_NO_FATAL_FAILURE(expectTargetUpdate(restarted, kEcmp));
  EXPECT_TRUE(restarted.awaitProgrammedRoute(kControl, {"alpha", "beta"}, 0ms));
}

TEST_F(RibPolicyPersistenceE2ETest, SkipsExpiredPolicyOnFirstSync) {
  std::ofstream file{FLAGS_rib_policy_file};
  file << unixSeconds() - 60 << '\n'
       << std::chrono::milliseconds{kPolicyTtl}.count() << '\n'
       << SimpleJSONSerializer::serialize<std::string>(makePolicy());
  file.close();
  ASSERT_TRUE(file);

  OpenrE2eLab restarted{makeTopology()};
  restarted.startFibServiceObservation();
  restarted.start();
  ASSERT_NO_FATAL_FAILURE(expectFirstSync(restarted, kEcmp));

  folly::EventBase evb;
  auto ctrl = connect(evb, restarted.controlPort());
  thrift::RibPolicy actual;
  try {
    ctrl.sync_getRibPolicy(actual);
    ADD_FAILURE() << "An expired persisted policy was returned by OpenrCtrl";
  } catch (const thrift::OpenrError& error) {
    EXPECT_EQ("RibPolicy is not configured", *error.message());
  }
}

} // namespace
} // namespace openr::e2e
