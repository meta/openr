/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string_view>

#include <folly/IPAddress.h>
#include <gtest/gtest.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/MultiNodeLab.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Node = MultiNodeLab::Node;
using Call = MockNetlinkFibHandler::UnicastCall;
using Clock = std::chrono::steady_clock;
constexpr auto kTimeout = 20s;
constexpr auto kOpenrClient = static_cast<int16_t>(thrift::FibClient::OPENR);

std::optional<Call>
awaitCall(
    MultiNodeLab& lab, Node node, std::string_view method, const char* cidr) {
  const auto deadline = Clock::now() + kTimeout;
  const auto target = folly::IPAddress::createNetwork(cidr);
  const auto matches = [&target](const thrift::IpPrefix& prefix) {
    return toIPNetwork(prefix) == target;
  };
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    auto call = lab.awaitFibCall(
        node, std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (call && call->method == method &&
        (std::ranges::any_of(call->prefixes, matches) ||
         std::ranges::any_of(call->routes, [&](const auto& route) {
           return matches(*route.dest());
         }))) {
      return call;
    }
  }
  return std::nullopt;
}

void
expectNextHop(
    const Call& call,
    const char* cidr,
    const char* interface,
    const char* address) {
  const auto prefix = folly::IPAddress::createNetwork(cidr);
  const auto route = std::ranges::find_if(call.routes, [&](const auto& item) {
    return toIPNetwork(*item.dest()) == prefix;
  });
  ASSERT_NE(call.routes.end(), route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& nextHop = *route->nextHops()->front().address();
  EXPECT_EQ(interface, nextHop.ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{address}, toIPAddress(nextHop));
}

TEST(MultiNodeRoutingE2ETest, DeliversAndWithdrawsPrefixesThroughRealTransit) {
  constexpr char kFromA[] = "2001:db8:a::/64";
  constexpr char kFromS[] = "2001:db8:d::/64";
  MultiNodeLab lab;
  for (const auto node : {Node::A, Node::B}) {
    SCOPED_TRACE(node == Node::A ? "A" : "B");
    const auto sync = lab.awaitFibCall(node, kTimeout);
    ASSERT_TRUE(sync && sync->accepted && sync->clientId == kOpenrClient);
    ASSERT_EQ("syncFib", sync->method);
  }

  lab.setPrefix(Node::S, kFromS, /*advertised=*/true);
  const auto atB = awaitCall(lab, Node::B, "addUnicastRoutes", kFromS);
  const auto atA = awaitCall(lab, Node::A, "addUnicastRoutes", kFromS);
  ASSERT_TRUE(atB && atB->accepted && atB->clientId == kOpenrClient) << "B";
  ASSERT_TRUE(atA && atA->accepted && atA->clientId == kOpenrClient) << "A";
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*atB, kFromS, "b-s", "fe80::d"));
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*atA, kFromS, "a-b", "fe80::b"));

  ASSERT_FALSE(lab.awaitAPrefixAtS(kFromA, /*advertised=*/true, 0ms));
  lab.setPrefix(Node::A, kFromA, /*advertised=*/true);
  ASSERT_TRUE(lab.awaitAPrefixAtS(kFromA, /*advertised=*/true, kTimeout));
  lab.setPrefix(Node::A, kFromA, /*advertised=*/false);
  EXPECT_TRUE(lab.awaitAPrefixAtS(kFromA, /*advertised=*/false, kTimeout));

  lab.setPrefix(Node::S, kFromS, /*advertised=*/false);
  for (const auto node : {Node::B, Node::A}) {
    SCOPED_TRACE(node == Node::A ? "A" : "B");
    const auto removal = awaitCall(lab, node, "deleteUnicastRoutes", kFromS);
    ASSERT_TRUE(
        removal && removal->accepted && removal->clientId == kOpenrClient);
  }
}

} // namespace
} // namespace openr::e2e
