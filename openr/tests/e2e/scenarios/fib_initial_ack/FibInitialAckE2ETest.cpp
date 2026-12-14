/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <iterator>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Call = OpenrE2eLab::FibServiceCall;
using Prefixes = std::set<std::string>;
constexpr auto kTimeout = 25s;
constexpr auto kObservation = 400ms;
constexpr auto kOpenr = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "observer";
constexpr char kAlpha[] = "2001:db8:aa10::/48";
constexpr char kBeta[] = "2001:db8:bb10::/48";
constexpr char kUngated[] = "2001:db8:cc10::/48";
constexpr char kLiveMarker[] = "2001:db8:dd10::/48";

thrift::OriginatedPrefix
origin(const char* prefix, bool installToFib) {
  thrift::OriginatedPrefix value;
  value.prefix() = prefix;
  value.install_to_fib() = installToFib;
  value.minimum_supporting_routes() = 0;
  return value;
}

void
configure(thrift::OpenrConfig& config) {
  config.enable_rib_policy() = false;
  config.originated_prefixes() = std::vector{
      origin(kAlpha, /*installToFib=*/true),
      origin(kBeta, /*installToFib=*/true),
      origin(kUngated, /*installToFib=*/false)};
}

Prefixes
prefixes(const std::vector<std::string>& names) {
  return {names.begin(), names.end()};
}

void
expectDropPayload(const Call& call, const Prefixes& expected) {
  EXPECT_EQ(kOpenr, call.clientId);
  EXPECT_EQ(expected, prefixes(call.prefixes));
  ASSERT_EQ(expected.size(), call.routes.size());
  Prefixes destinations;
  for (const auto& route : call.routes) {
    EXPECT_TRUE(route.nextHops()->empty());
    destinations.insert(
        folly::IPAddress::networkToString(toIPNetwork(*route.dest())));
  }
  EXPECT_EQ(expected, destinations);
}

void
expectInitialSync(
    OpenrE2eLab& lab, const Prefixes& failed, const Prefixes& accepted) {
  const auto call = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(call) << "Missing first FibService sync";
  EXPECT_EQ("syncFib", call->method);
  EXPECT_FALSE(call->accepted);
  EXPECT_EQ(failed, prefixes(call->failedAddPrefixes));
  EXPECT_EQ(accepted, prefixes(call->acceptedPrefixes));
  EXPECT_TRUE(call->failedDeletePrefixes.empty());
  expectDropPayload(*call, {kAlpha, kBeta});
}

void
expectRetry(
    OpenrE2eLab& lab,
    const char* newlyAccepted,
    const char* stillRejected = nullptr) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(call) << "Missing accepted retry for " << newlyAccepted;
    EXPECT_EQ("addUnicastRoutes", call->method);
    const auto included = prefixes(call->prefixes);
    EXPECT_FALSE(included.empty());
    EXPECT_TRUE(std::ranges::includes(Prefixes{kAlpha, kBeta}, included));
    EXPECT_TRUE(call->failedDeletePrefixes.empty());
    expectDropPayload(*call, included);
    const auto accepted = prefixes(call->acceptedPrefixes);
    if (stillRejected) {
      EXPECT_FALSE(accepted.contains(stillRejected));
    }
    Prefixes failed;
    std::ranges::set_difference(
        included, accepted, std::inserter(failed, failed.end()));
    EXPECT_EQ(failed, prefixes(call->failedAddPrefixes));
    if (accepted.contains(newlyAccepted)) {
      return;
    }
  }
  FAIL() << "Deadline expired before accepted write for " << newlyAccepted;
}

void
expectPeerRoute(OpenrE2eLab& lab, const char* prefix) {
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeer, prefix, /*isAdvertised=*/true, kTimeout))
      << prefix;
}

void
expectRejected(OpenrE2eLab& lab, const char* prefix) {
  EXPECT_FALSE(
      lab.awaitPeerPrefix(kPeer, prefix, /*isAdvertised=*/true, kObservation))
      << prefix;
  EXPECT_TRUE(lab.awaitRouteAbsent(prefix, 0ms)) << prefix;
}

TEST(FibInitialAckE2ETest, PartialFirstSyncExportsAcceptedSiblingOnly) {
  OpenrE2eLab lab{kDut, configure};
  lab.addPeer(kPeer);
  lab.setFibServiceRejectedPrefixes({kAlpha});
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_NO_FATAL_FAILURE(expectInitialSync(lab, {kAlpha}, {kBeta}));
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kUngated));
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kBeta));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kBeta, {}, kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectRejected(lab, kAlpha));

  lab.setFibServiceRejectedPrefixes({});
  ASSERT_NO_FATAL_FAILURE(expectRetry(lab, kAlpha));
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kAlpha));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kAlpha, {}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kBeta, {}, 0ms));
}

TEST(FibInitialAckE2ETest, AllRejectedFirstSyncStillReleasesUngatedExports) {
  OpenrE2eLab lab{kDut, configure};
  lab.addPeer(kPeer);
  lab.setFibServiceRejectedPrefixes({kAlpha, kBeta});
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_NO_FATAL_FAILURE(expectInitialSync(lab, {kAlpha, kBeta}, {}));
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kUngated));
  ASSERT_NO_FATAL_FAILURE(expectRejected(lab, kAlpha));
  ASSERT_NO_FATAL_FAILURE(expectRejected(lab, kBeta));

  lab.setFibServiceRejectedPrefixes({kBeta});
  ASSERT_NO_FATAL_FAILURE(expectRetry(lab, kAlpha, kBeta));
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kAlpha));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kAlpha, {}, kTimeout));
  lab.advertiseLocalPrefix(kLiveMarker);
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kLiveMarker));
  ASSERT_NO_FATAL_FAILURE(expectRejected(lab, kBeta));

  lab.setFibServiceRejectedPrefixes({});
  ASSERT_NO_FATAL_FAILURE(expectRetry(lab, kBeta));
  ASSERT_NO_FATAL_FAILURE(expectPeerRoute(lab, kBeta));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kBeta, {}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kAlpha, {}, 0ms));
  EXPECT_TRUE(lab.awaitRouteAbsent(kUngated, 0ms));
}

} // namespace
} // namespace openr::e2e
