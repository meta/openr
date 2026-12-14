/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>
#include <openr/tests/e2e/scenarios/observers/PeerPrefixReader.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = 20s;
constexpr char kDut[] = "dut";
constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kReceiver[] = "receiver";
constexpr char kA[] = "A";
constexpr char kB[] = "B";
constexpr char kTarget[] = "2001:db8:10::/64";
constexpr char kSibling[] = "2001:db8:20::/64";
constexpr char kMarker[] = "2001:db8:30::/64";

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kA, kB};
  NodeOptions upstream;
  upstream.areas = {kA};
  NodeOptions receiver;
  receiver.areas = {kB};
  LinkOptions alpha;
  alpha.name = "primary";
  alpha.area = kA;
  return TopologyBuilder{"fib-rejected-export"}
      .realNode(kDut, dut)
      .syntheticNode(kAlpha, upstream)
      .syntheticNode(kBeta, upstream)
      .syntheticNode(kReceiver, receiver)
      .link(kDut, kAlpha, alpha)
      .link(kDut, kBeta, LinkOptions{.area = kA})
      .link(kDut, kReceiver, LinkOptions{.area = kB})
      .build();
}

template <typename Predicate>
std::optional<FibCall>
awaitWrite(OpenrE2eLab& lab, Predicate matches) {
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    if (!call || matches(*call)) {
      return call;
    }
  }
  return std::nullopt;
}

TEST(FibRejectedExportE2ETest, RejectingReplacementWithdrawsLiveRibExport) {
  OpenrE2eLab lab{makeTopology()};
  lab.start();
  const PrefixOptions areaA{.area = kA};
  for (const auto* prefix : {kTarget, kSibling}) {
    lab.advertisePrefix(kAlpha, prefix, areaA);
    lab.advertisePrefix(kBeta, prefix, areaA);
    ASSERT_TRUE(lab.awaitProgrammedRoute(prefix, {kAlpha, kBeta}, kTimeout));
    ASSERT_TRUE(lab.awaitPeerPrefix(
        kReceiver, prefix, /*isAdvertised=*/true, kTimeout));
  }
  PeerPrefixReader downstream{lab.controlPort(), kReceiver, kB};
  const auto advertised = downstream.read(kDut, kTarget);
  ASSERT_TRUE(advertised && !*advertised->database.deletePrefix());

  lab.setFibServiceRejectedPrefixes({kTarget});
  lab.startFibServiceObservation();
  lab.setLinkMetric("primary", kDut, 100);
  const auto partial = awaitWrite(lab, [](const FibCall& call) {
    return call.method == "addUnicastRoutes" &&
        std::ranges::find(call.prefixes, kSibling) != call.prefixes.end();
  });
  ASSERT_TRUE(partial);
  EXPECT_EQ((std::vector<std::string>{kTarget}), partial->failedAddPrefixes);
  EXPECT_EQ((std::vector<std::string>{kSibling}), partial->acceptedPrefixes);
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kReceiver, kTarget, /*isAdvertised=*/false, kTimeout));
  const auto withdrawn = downstream.read(kDut, kTarget);
  ASSERT_TRUE(withdrawn && *withdrawn->database.deletePrefix());
  EXPECT_GT(withdrawn->version, advertised->version);

  lab.advertisePrefix(kBeta, kMarker, areaA);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kReceiver, kMarker, /*isAdvertised=*/true, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kAlpha, kBeta}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kSibling, {kBeta}, 0ms));
  const auto sibling = downstream.read(kDut, kSibling);
  ASSERT_TRUE(sibling && !*sibling->database.deletePrefix());
  PeerPrefixReader upstream{lab.controlPort(), kAlpha, kA};
  const auto source = upstream.read(kAlpha, kTarget);
  ASSERT_TRUE(source && !*source->database.deletePrefix());

  lab.setFibServiceRejectedPrefixes({});
  const auto accepted = awaitWrite(lab, [](const FibCall& call) {
    return call.accepted && call.method == "addUnicastRoutes" &&
        std::ranges::find(call.prefixes, kTarget) != call.prefixes.end();
  });
  ASSERT_TRUE(accepted);
  EXPECT_EQ((std::vector<std::string>{kTarget}), accepted->prefixes);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kBeta}, 0ms));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kReceiver, kTarget, /*isAdvertised=*/true, kTimeout));
  const auto restored = downstream.read(kDut, kTarget);
  ASSERT_TRUE(restored && !*restored->database.deletePrefix());
  EXPECT_GT(restored->version, withdrawn->version);
  ASSERT_EQ(1, restored->database.prefixEntries()->size());
  const auto& entry = restored->database.prefixEntries()->front();
  EXPECT_EQ(thrift::PrefixType::RIB, *entry.type());
  EXPECT_EQ((std::vector<std::string>{kA}), *entry.area_stack());
}

} // namespace
} // namespace openr::e2e
