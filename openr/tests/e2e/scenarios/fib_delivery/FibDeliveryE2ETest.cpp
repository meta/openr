/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include <gtest/gtest.h>

#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using Clock = std::chrono::steady_clock;
constexpr auto kTimeout = std::chrono::seconds{15};
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kPeer[] = "spine";
constexpr char kOldPrefix[] = "2001:db8:80::/64";
constexpr char kLatestPrefix[] = "2001:db8:90::/64";
constexpr char kSupersededPrefix[] = "2001:db8:a0::/64";

std::optional<OpenrE2eLab::FibServiceCall>
awaitCallBefore(OpenrE2eLab& lab, Clock::time_point deadline) {
  const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  if (remaining <= std::chrono::milliseconds::zero()) {
    return std::nullopt;
  }
  return lab.awaitFibServiceCall(remaining);
}

class FibDeliveryE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.addPeer(kPeer);
    lab_.startFibServiceObservation();
    lab_.start();
    ASSERT_TRUE(lab_.awaitAdjacency(kPeer, /*isUp=*/true, kTimeout));
    lab_.advertisePrefix(kPeer, kOldPrefix);

    const auto deadline = Clock::now() + kTimeout;
    for (;;) {
      const auto call = awaitCallBefore(lab_, deadline);
      ASSERT_TRUE(call) << "FibService did not receive initial syncFib";
      if (call->method == "syncFib") {
        ASSERT_EQ(kFibClient, call->clientId);
        ASSERT_TRUE(call->accepted);
        break;
      }
    }
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kOldPrefix, {kPeer}, kTimeout));
    lab_.startFibServiceObservation();
  }

  void
  expectNextAcceptedCall(
      std::string_view method, const std::vector<std::string>& prefixes) {
    const auto call = lab_.awaitFibServiceCall(kTimeout);
    ASSERT_TRUE(call) << "FibService did not receive " << method;
    EXPECT_EQ(method, call->method);
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(call->accepted);
    EXPECT_EQ(prefixes, call->prefixes);
  }

  void
  awaitRejectedCall(std::string_view method, std::string_view prefix) {
    const auto deadline = Clock::now() + kTimeout;
    while (const auto call = awaitCallBefore(lab_, deadline)) {
      ASSERT_EQ(kFibClient, call->clientId);
      ASSERT_FALSE(call->accepted) << call->method;
      if (call->method != method) {
        continue;
      }
      for (const auto& attempted : call->prefixes) {
        if (attempted == prefix) {
          return;
        }
      }
    }
    FAIL() << "FibService did not reject " << method << " for " << prefix;
  }

  OpenrE2eLab lab_{"dut"};
};

TEST_F(FibDeliveryE2ETest, RestartSyncReplaysOnlyTheRetainedPrefix) {
  lab_.advertisePrefix(kPeer, kLatestPrefix);
  ASSERT_NO_FATAL_FAILURE(
      expectNextAcceptedCall("addUnicastRoutes", {kLatestPrefix}));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kLatestPrefix, {kPeer}, kTimeout));

  lab_.withdrawPrefix(kPeer, kOldPrefix);
  ASSERT_NO_FATAL_FAILURE(
      expectNextAcceptedCall("deleteUnicastRoutes", {kOldPrefix}));
  ASSERT_TRUE(lab_.awaitRouteAbsent(kOldPrefix, kTimeout));

  lab_.restartFibService();
  ASSERT_NO_FATAL_FAILURE(expectNextAcceptedCall("syncFib", {kLatestPrefix}));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kLatestPrefix, {kPeer}, kTimeout));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kOldPrefix, std::chrono::milliseconds{0}));
}

TEST_F(FibDeliveryE2ETest, WriteRecoveryRetriesLatestAddAndOldDelete) {
  lab_.setFibServiceWriteHealthy(/*isHealthy=*/false);
  lab_.advertisePrefix(kPeer, kSupersededPrefix);
  ASSERT_NO_FATAL_FAILURE(
      awaitRejectedCall("addUnicastRoutes", kSupersededPrefix));

  lab_.withdrawPrefix(kPeer, kSupersededPrefix);
  ASSERT_NO_FATAL_FAILURE(
      awaitRejectedCall("deleteUnicastRoutes", kSupersededPrefix));
  lab_.withdrawPrefix(kPeer, kOldPrefix);
  ASSERT_NO_FATAL_FAILURE(awaitRejectedCall("deleteUnicastRoutes", kOldPrefix));
  lab_.advertisePrefix(kPeer, kLatestPrefix);
  ASSERT_NO_FATAL_FAILURE(awaitRejectedCall("addUnicastRoutes", kLatestPrefix));

  constexpr auto kSnapshot = std::chrono::milliseconds{0};
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kOldPrefix, {kPeer}, kSnapshot));
  ASSERT_TRUE(lab_.awaitRouteAbsent(kSupersededPrefix, kSnapshot));
  ASSERT_TRUE(lab_.awaitRouteAbsent(kLatestPrefix, kSnapshot));

  lab_.setFibServiceWriteHealthy(/*isHealthy=*/true);
  bool addedLatest = false;
  bool deletedOld = false;
  const auto deadline = Clock::now() + kTimeout;
  while (!addedLatest || !deletedOld) {
    const auto call = awaitCallBefore(lab_, deadline);
    ASSERT_TRUE(call) << "add latest accepted: " << addedLatest
                      << "; delete old accepted: " << deletedOld;
    ASSERT_EQ(kFibClient, call->clientId);
    if (!call->accepted) {
      continue;
    }
    if (call->method == "deleteUnicastRoutes") {
      ASSERT_FALSE(call->prefixes.empty());
      for (const auto& prefix : call->prefixes) {
        ASSERT_TRUE(prefix == kOldPrefix || prefix == kSupersededPrefix)
            << prefix;
        deletedOld |= prefix == kOldPrefix;
      }
    } else {
      ASSERT_EQ("addUnicastRoutes", call->method);
      ASSERT_EQ(std::vector<std::string>{kLatestPrefix}, call->prefixes);
      addedLatest = true;
    }
  }
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kLatestPrefix, {kPeer}, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kOldPrefix, kSnapshot));
  EXPECT_TRUE(lab_.awaitRouteAbsent(kSupersededPrefix, kSnapshot));
}

} // namespace
} // namespace openr::e2e
