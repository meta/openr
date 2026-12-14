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
#include <utility>
#include <vector>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using FibCall = OpenrE2eLab::FibServiceCall;

constexpr char kSubject[] = "flapping-spine";
constexpr char kHealthy[] = "healthy-spine";
constexpr char kSubjectIf[] = "e2e-dut-1";
constexpr char kHealthyIf[] = "e2e-dut-2";
constexpr char kSubjectNextHop[] = "fe80::201";
constexpr char kHealthyNextHop[] = "fe80::202";
constexpr char kSubjectPrefix[] = "2001:db8:a1:1::/64";
constexpr char kHealthyPrefix[] = "2001:db8:a1:2::/64";
constexpr char kLivePrefix[] = "2001:db8:a1:3::/64";
constexpr auto kInitialBackoff = 16'000ms;
constexpr auto kMaxBackoff = 2 * kInitialBackoff;
constexpr auto kSparkHello = 1s;
constexpr auto kQuietWindow = 4 * kSparkHello;
constexpr auto kProgressBudget = kInitialBackoff / 3;
constexpr auto kConvergence = 30s;
constexpr int kRpcTimeoutMs = 2000;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);

void
configure(thrift::OpenrConfig& config) {
  auto& linkMonitor = *config.link_monitor_config();
  linkMonitor.linkflap_initial_backoff_ms() = kInitialBackoff.count();
  linkMonitor.linkflap_max_backoff_ms() = kMaxBackoff.count();
  config.spark_config()->hello_time_s() = kSparkHello.count();
  config.enable_rib_policy() = false;
}

thrift::InterfaceDetails
readSubjectLink(CtrlClient& ctrl) {
  thrift::DumpLinksReply reply;
  ctrl.sync_getInterfaces(reply);
  return reply.interfaceDetails()->at(kSubjectIf);
}

std::optional<std::string>
readSubjectNeighborState(CtrlClient& ctrl) {
  std::vector<thrift::SparkNeighbor> neighbors;
  ctrl.sync_getNeighbors(neighbors);
  const auto subject =
      std::ranges::find_if(neighbors, [](const auto& neighbor) {
        return *neighbor.nodeName() == kSubject &&
            *neighbor.localIfName() == kSubjectIf;
      });
  if (subject == neighbors.end()) {
    return std::nullopt;
  }
  return *subject->state();
}

void
expectSparkNeighbor(CtrlClient& ctrl, bool established) {
  const auto state = readSubjectNeighborState(ctrl);
  if (established) {
    EXPECT_EQ("ESTABLISHED", state.value_or("absent"));
  } else {
    EXPECT_FALSE(state.has_value());
  }
}

bool
mentions(const std::vector<std::string>& prefixes, std::string_view prefix) {
  return std::ranges::find(prefixes, prefix) != prefixes.end();
}

const thrift::UnicastRoute*
findRoute(const FibCall& call, const char* prefix) {
  const auto dest = toIpPrefix(prefix);
  const auto it = std::ranges::find_if(
      call.routes, [&](const auto& route) { return *route.dest() == dest; });
  return it == call.routes.end() ? nullptr : &*it;
}

template <typename Match>
std::optional<FibCall>
awaitFibCall(OpenrE2eLab& lab, Clock::time_point deadline, Match matches) {
  while (true) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    if (remaining <= 0ms) {
      return std::nullopt;
    }
    auto call = lab.awaitFibServiceCall(remaining);
    if (!call || matches(*call)) {
      return call;
    }
  }
}

bool
programsSubject(const FibCall& call) {
  return findRoute(call, kSubjectPrefix) != nullptr;
}

bool
awaitSparkReadmission(
    OpenrE2eLab& lab, CtrlClient& ctrl, std::optional<FibCall>& routeInstall) {
  const auto deadline = Clock::now() + kInitialBackoff + kConvergence;
  while (Clock::now() < deadline) {
    const auto link = readSubjectLink(ctrl);
    if (*link.info()->isUp() && !link.linkFlapBackOffMs().has_value() &&
        readSubjectNeighborState(ctrl).has_value()) {
      return true;
    }

    // Keep capturing route writes between public state snapshots.
    const auto probeDeadline = std::min(deadline, Clock::now() + kSparkHello);
    if (auto call = awaitFibCall(lab, probeDeadline, programsSubject);
        call && !routeInstall) {
      EXPECT_FALSE(readSubjectLink(ctrl).linkFlapBackOffMs().has_value())
          << "FibService saw an install before link backoff cleared";
      routeInstall = std::move(call);
    }
  }
  return false;
}

void
expectAcceptedInstall(
    const FibCall& call,
    const char* prefix,
    const char* interfaceName,
    const char* nextHopAddress) {
  SCOPED_TRACE(prefix);
  EXPECT_EQ(kFibClient, call.clientId);
  EXPECT_TRUE(call.accepted);
  EXPECT_TRUE(mentions(call.acceptedPrefixes, prefix));
  const auto* route = findRoute(call, prefix);
  ASSERT_NE(nullptr, route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& address = *route->nextHops()->front().address();
  EXPECT_EQ(interfaceName, address.ifName().value_or(""));
  EXPECT_EQ(nextHopAddress, toIPAddress(address).str());
}

TEST(LinkDampeningE2ETest, RestoredCarrierWaitsForBackoffBeforeRouteReinstall) {
  OpenrE2eLab lab{"dut", configure};
  lab.addPeer(kSubject);
  lab.addPeer(kHealthy);
  lab.start();

  folly::EventBase evb;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(
          &evb, "::1", lab.controlPort(), kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  CtrlClient ctrl{std::move(channel)};

  lab.startFibServiceObservation();
  lab.advertisePrefix(kSubject, kSubjectPrefix);
  const auto subjectInstall =
      awaitFibCall(lab, Clock::now() + kConvergence, [](const FibCall& call) {
        return findRoute(call, kSubjectPrefix) != nullptr;
      });
  ASSERT_TRUE(subjectInstall);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedInstall(
      *subjectInstall, kSubjectPrefix, kSubjectIf, kSubjectNextHop));
  lab.advertisePrefix(kHealthy, kHealthyPrefix);
  const auto healthyInstall =
      awaitFibCall(lab, Clock::now() + kConvergence, [](const FibCall& call) {
        return findRoute(call, kHealthyPrefix) != nullptr;
      });
  ASSERT_TRUE(healthyInstall);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedInstall(
      *healthyInstall, kHealthyPrefix, kHealthyIf, kHealthyNextHop));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kSubjectPrefix, {kSubject}, 0ms));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, 0ms));
  expectSparkNeighbor(ctrl, /*established=*/true);
  const auto initial = readSubjectLink(ctrl);
  ASSERT_TRUE(*initial.info()->isUp());
  ASSERT_FALSE(initial.linkFlapBackOffMs().has_value());

  lab.setLinkUp(kSubject, /*isUp=*/false);
  const auto deletion = awaitFibCall(
      lab, Clock::now() + kProgressBudget, [](const FibCall& call) {
        return mentions(call.prefixes, kSubjectPrefix);
      });
  ASSERT_TRUE(deletion) << "Expected the subject route withdrawal";
  ASSERT_EQ("deleteUnicastRoutes", deletion->method);
  ASSERT_EQ(kFibClient, deletion->clientId);
  ASSERT_TRUE(deletion->accepted);
  ASSERT_TRUE(mentions(deletion->acceptedPrefixes, kSubjectPrefix));
  ASSERT_TRUE(lab.awaitRouteAbsent(kSubjectPrefix, 0ms));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, 0ms));
  const auto down = readSubjectLink(ctrl);
  ASSERT_FALSE(*down.info()->isUp());
  ASSERT_GT(down.linkFlapBackOffMs().value_or(0), 0);
  EXPECT_LE(down.linkFlapBackOffMs().value(), kInitialBackoff.count());

  const auto progressDeadline = Clock::now() + kProgressBudget;
  lab.setLinkUp(kSubject, /*isUp=*/true);
  auto rawUp = readSubjectLink(ctrl);
  while (!*rawUp.info()->isUp() && Clock::now() < progressDeadline) {
    rawUp = readSubjectLink(ctrl);
  }
  ASSERT_TRUE(*rawUp.info()->isUp());
  ASSERT_GT(rawUp.linkFlapBackOffMs().value_or(0), 0);

  lab.advertisePrefix(kHealthy, kLivePrefix);
  const auto live =
      awaitFibCall(lab, progressDeadline, [](const FibCall& call) {
        return findRoute(call, kLivePrefix) || findRoute(call, kSubjectPrefix);
      });
  ASSERT_TRUE(live) << "Expected a fresh route from the independent peer";
  ASSERT_EQ(nullptr, findRoute(*live, kSubjectPrefix))
      << "Subject route programmed before the live control";
  ASSERT_EQ("addUnicastRoutes", live->method);
  ASSERT_NO_FATAL_FAILURE(
      expectAcceptedInstall(*live, kLivePrefix, kHealthyIf, kHealthyNextHop));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kLivePrefix, {kHealthy}, 0ms));

  // The public link view reports raw carrier; Spark consumes dampened state.
  const auto up = readSubjectLink(ctrl);
  ASSERT_TRUE(*up.info()->isUp());
  ASSERT_GT(
      up.linkFlapBackOffMs().value_or(0),
      std::chrono::milliseconds{kQuietWindow + kSparkHello}.count());
  expectSparkNeighbor(ctrl, /*established=*/false);
  ASSERT_TRUE(lab.awaitRouteAbsent(kSubjectPrefix, 0ms));

  /* Force fresh peer hellos while LinkMonitor still reports backoff. */
  lab.restartPeerDiscovery(kSubject);
  const auto early =
      awaitFibCall(lab, Clock::now() + kQuietWindow, [](const FibCall& call) {
        return findRoute(call, kSubjectPrefix) != nullptr;
      });
  ASSERT_FALSE(early) << "FibService saw an install during carrier backoff";
  const auto stillBackingOff = readSubjectLink(ctrl);
  ASSERT_TRUE(*stillBackingOff.info()->isUp());
  ASSERT_GT(stillBackingOff.linkFlapBackOffMs().value_or(0), 0);
  expectSparkNeighbor(ctrl, /*established=*/false);
  ASSERT_TRUE(lab.awaitRouteAbsent(kSubjectPrefix, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kLivePrefix, {kHealthy}, 0ms));

  std::optional<FibCall> recovered;
  ASSERT_TRUE(awaitSparkReadmission(lab, ctrl, recovered))
      << "Expected Spark readmission without new carrier";
  if (!recovered) {
    recovered = awaitFibCall(lab, Clock::now() + kConvergence, programsSubject);
  }
  ASSERT_TRUE(recovered) << "Expected the readmitted peer's route to return";
  ASSERT_EQ("addUnicastRoutes", recovered->method);
  ASSERT_NO_FATAL_FAILURE(expectAcceptedInstall(
      *recovered, kSubjectPrefix, kSubjectIf, kSubjectNextHop));
  const auto restored = readSubjectLink(ctrl);
  EXPECT_TRUE(*restored.info()->isUp());
  EXPECT_FALSE(restored.linkFlapBackOffMs().has_value());
  expectSparkNeighbor(ctrl, /*established=*/true);
  EXPECT_TRUE(lab.awaitProgrammedRoute(kSubjectPrefix, {kSubject}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthyPrefix, {kHealthy}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kLivePrefix, {kHealthy}, 0ms));
}

} // namespace
} // namespace openr::e2e
