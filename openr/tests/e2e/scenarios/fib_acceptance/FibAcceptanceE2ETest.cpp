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
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using Clock = std::chrono::steady_clock;
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = std::chrono::seconds{20};
constexpr auto kSnapshot = std::chrono::milliseconds{0};
constexpr auto kQuietWindow = std::chrono::milliseconds{250};
constexpr auto kExportWindow = std::chrono::seconds{2};
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);

constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kRejected[] = "2001:db8:10::/64";
constexpr char kSibling[] = "2001:db8:20::/64";
constexpr char kControl[] = "2001:db8:30::/64";

std::optional<FibCall>
awaitCallBefore(OpenrE2eLab& lab, Clock::time_point deadline) {
  const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  if (remaining <= kSnapshot) {
    return std::nullopt;
  }
  return lab.awaitFibServiceCall(remaining);
}

std::vector<std::string>
sorted(std::vector<std::string> prefixes) {
  std::sort(prefixes.begin(), prefixes.end());
  return prefixes;
}

void
expectBatch(
    const FibCall& call,
    std::string_view method,
    const std::vector<std::string>& requested,
    const std::vector<std::string>& accepted,
    const std::vector<std::string>& failed) {
  EXPECT_EQ(method, call.method);
  EXPECT_EQ(kFibClient, call.clientId);
  EXPECT_EQ(failed.empty(), call.accepted);
  EXPECT_EQ(sorted(requested), sorted(call.prefixes));
  EXPECT_EQ(sorted(accepted), sorted(call.acceptedPrefixes));
  EXPECT_EQ(sorted(failed), sorted(call.failedAddPrefixes));
  EXPECT_TRUE(call.failedDeletePrefixes.empty());
}

class FibAcceptanceE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.addPeer(kAlpha);
    lab_.addPeer(kBeta);
    lab_.start();
    ASSERT_TRUE(lab_.awaitAdjacency(kAlpha, /*isUp=*/true, kTimeout));
    ASSERT_TRUE(lab_.awaitAdjacency(kBeta, /*isUp=*/true, kTimeout));

    for (const auto* prefix : {kRejected, kSibling}) {
      lab_.advertisePrefix(kAlpha, prefix);
      lab_.advertisePrefix(kBeta, prefix);
      ASSERT_TRUE(lab_.awaitProgrammedRoute(prefix, {kAlpha, kBeta}, kTimeout));
    }
    lab_.advertisePrefix(kBeta, kControl);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kTimeout));
    lab_.setFibServiceRejectedPrefixes({kRejected});
    lab_.startFibServiceObservation();
  }

  void
  expectTargetOnlyRecovery() {
    lab_.setFibServiceRejectedPrefixes({});
    const auto deadline = Clock::now() + kTimeout;
    while (const auto call = awaitCallBefore(lab_, deadline)) {
      if (call->accepted) {
        expectBatch(*call, "addUnicastRoutes", {kRejected}, {kRejected}, {});
        EXPECT_FALSE(lab_.awaitFibServiceCall(kQuietWindow));
        return;
      }
      expectBatch(*call, "addUnicastRoutes", {kRejected}, {}, {kRejected});
    }
    FAIL() << "FibService did not accept the targeted retry";
  }

  OpenrE2eLab lab_{"dut"};
};

TEST_F(FibAcceptanceE2ETest, IncrementalBatchRetriesOnlyRejectedPrefix) {
  /* One public metric change shifts both ECMP routes to beta in one SPF run. */
  lab_.setLinkMetric(kAlpha, 100);

  const auto batch = lab_.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(batch);
  expectBatch(
      *batch,
      "addUnicastRoutes",
      {kRejected, kSibling},
      {kSibling},
      {kRejected});
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kRejected, {kAlpha, kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kSibling, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));

  ASSERT_NO_FATAL_FAILURE(expectTargetOnlyRecovery());
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kRejected, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kSibling, {kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
}

TEST_F(FibAcceptanceE2ETest, RestartSyncRetriesOnlyRejectedPrefix) {
  lab_.restartFibService();

  const auto batch = lab_.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(batch);
  expectBatch(
      *batch,
      "syncFib",
      {kRejected, kSibling, kControl},
      {kSibling, kControl},
      {kRejected});
  EXPECT_TRUE(lab_.awaitRouteAbsent(kRejected, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kSibling, {kAlpha, kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));

  ASSERT_NO_FATAL_FAILURE(expectTargetOnlyRecovery());
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kRejected, {kAlpha, kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kSibling, {kAlpha, kBeta}, kSnapshot));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kSnapshot));
}

constexpr char kOrigin[] = "origin";
constexpr char kObserver[] = "observer";
constexpr char kGatedAggregate[] = "2001:db8:100::/48";
constexpr char kControlAggregate[] = "2001:db8:200::/48";
constexpr char kGatedSupport[] = "2001:db8:100:1::/64";
constexpr char kControlSupport[] = "2001:db8:200:1::/64";

thrift::OriginatedPrefix
makeAggregate(const char* cidr, bool installToFib) {
  thrift::OriginatedPrefix prefix;
  prefix.prefix() = cidr;
  prefix.minimum_supporting_routes() = 1;
  prefix.install_to_fib() = installToFib;
  return prefix;
}

Topology
aggregateTopology() {
  NodeOptions dut;
  dut.customizeConfig = [](thrift::OpenrConfig& config) {
    config.originated_prefixes() = std::vector{
        makeAggregate(kGatedAggregate, /*installToFib=*/true),
        makeAggregate(kControlAggregate, /*installToFib=*/false)};
  };
  return TopologyBuilder{"fib-ack"}
      .router("dut", dut)
      .peer(kOrigin)
      .peer(kObserver)
      .link("dut", kOrigin)
      .link("dut", kObserver)
      .build();
}

void
expectAggregateWrite(OpenrE2eLab& lab, bool accepted) {
  const auto deadline = Clock::now() + kTimeout;
  while (const auto call = awaitCallBefore(lab, deadline)) {
    if (call->method != "addUnicastRoutes" && call->method != "syncFib") {
      continue;
    }
    const auto& outcome =
        accepted ? call->acceptedPrefixes : call->failedAddPrefixes;
    if (std::find(outcome.begin(), outcome.end(), kGatedAggregate) !=
        outcome.end()) {
      EXPECT_EQ(kFibClient, call->clientId);
      return;
    }
  }
  FAIL() << "FibService did not report " << kGatedAggregate
         << " with accepted=" << accepted;
}

TEST(FibAggregateAckE2ETest, OriginatedAggregateWaitsForPlatformAcceptance) {
  OpenrE2eLab lab{aggregateTopology()};
  /* Reject warmboot programming too, so it cannot satisfy the later gate. */
  lab.setFibServiceRejectedPrefixes({kGatedAggregate});
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kOrigin, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kObserver, /*isUp=*/true, kTimeout));

  lab.advertisePrefix(kOrigin, kControlSupport);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControlSupport, {kOrigin}, kTimeout));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kObserver, kControlAggregate, /*isAdvertised=*/true, kTimeout));

  lab.startFibServiceObservation();
  lab.advertisePrefix(kOrigin, kGatedSupport);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kGatedSupport, {kOrigin}, kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectAggregateWrite(lab, /*accepted=*/false));
  EXPECT_TRUE(lab.awaitRouteAbsent(kGatedAggregate, kSnapshot));
  ASSERT_FALSE(lab.awaitPeerPrefix(
      kObserver, kGatedAggregate, /*isAdvertised=*/true, kExportWindow));

  lab.setFibServiceRejectedPrefixes({});
  ASSERT_NO_FATAL_FAILURE(expectAggregateWrite(lab, /*accepted=*/true));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kGatedAggregate, {}, kSnapshot));
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kObserver, kGatedAggregate, /*isAdvertised=*/true, kTimeout));
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kObserver, kControlAggregate, /*isAdvertised=*/true, kSnapshot));
  EXPECT_TRUE(lab.awaitRouteAbsent(kControlAggregate, kSnapshot));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kGatedSupport, {kOrigin}, kSnapshot));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControlSupport, {kOrigin}, kSnapshot));
}

} // namespace
} // namespace openr::e2e
