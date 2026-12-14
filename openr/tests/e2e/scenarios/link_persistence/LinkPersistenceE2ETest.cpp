/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <fstream>
#include <string>
#include <utility>

#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/testing/TestUtil.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;
constexpr auto kTimeout = 30s;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr int32_t kIncrement = 15;
constexpr char kDut[] = "dut";
constexpr char kPrimary[] = "primary";
constexpr char kBackup[] = "backup";
constexpr char kPrimaryIf[] = "dut-primary";
constexpr char kBackupIf[] = "dut-backup";
constexpr char kTarget[] = "2001:db8:76::/64";
constexpr char kControl[] = "2001:db8:77::/64";
constexpr char kMarker[] = "2001:db8:78::/64";

LinkOptions
edge(const char* interface, int32_t metric) {
  LinkOptions link;
  link.first.interfaceName = interface;
  link.metric = metric;
  return link;
}

Topology
makeTopology(std::string stateFile, std::string flagFile = {}) {
  NodeOptions dut;
  dut.customizeConfig = [stateFile = std::move(stateFile),
                         flagFile =
                             std::move(flagFile)](thrift::OpenrConfig& config) {
    config.persistent_config_store_path() = stateFile;
    config.assume_drained() = false;
    config.enable_soft_drain() = false;
    config.enable_rib_policy() = false;
    if (!flagFile.empty()) {
      config.undrained_flag_path() = flagFile;
    }
  };
  return TopologyBuilder{"link-state-restart"}
      .realNode(kDut, dut)
      .syntheticNode(kPrimary)
      .syntheticNode(kBackup)
      .link(kDut, kPrimary, edge(kPrimaryIf, 1))
      .link(kDut, kBackup, edge(kBackupIf, 5))
      .prefix(kPrimary, kTarget)
      .prefix(kBackup, kTarget)
      .prefix(kPrimary, kControl)
      .build();
}

Ctrl
connect(folly::EventBase& evb, uint16_t port) {
  constexpr int kRpcTimeoutMs = 5000;
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs));
  channel->setTimeout(kRpcTimeoutMs);
  return Ctrl{std::move(channel)};
}

void
expectFirstTargetWrite(OpenrE2eLab& lab, const char* expectedInterface) {
  const auto prefix = toIpPrefix(kTarget);
  const auto deadline = Clock::now() + kTimeout;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto call = lab.awaitFibServiceCall(
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
    ASSERT_TRUE(call) << "Missing target write";
    const auto route = std::ranges::find_if(
        call->routes, [&](const auto& r) { return *r.dest() == prefix; });
    if (route == call->routes.end()) {
      continue;
    }
    ASSERT_TRUE(call->accepted);
    ASSERT_EQ(kFibClient, call->clientId);
    ASSERT_EQ(1, route->nextHops()->size());
    EXPECT_EQ(
        expectedInterface,
        route->nextHops()->front().address()->ifName().value_or(""));
    return;
  }
  FAIL() << "FibService did not accept the initial target route";
}

void
expectRetainedControls(Ctrl& ctrl, bool overloaded) {
  thrift::DumpLinksReply links;
  ctrl.sync_getInterfaces(links);
  EXPECT_EQ(kDut, *links.thisNodeName());
  EXPECT_EQ(overloaded, *links.isOverloaded());
  ASSERT_TRUE(links.interfaceDetails()->contains(kPrimaryIf));
  const auto& primary = links.interfaceDetails()->at(kPrimaryIf);
  EXPECT_TRUE(*primary.info()->isUp());
  EXPECT_EQ(kIncrement, *primary.linkMetricIncrementVal());
}

TEST(LinkPersistenceE2ETest, RestoresSavedMetricAndAppliesUndrainedFlag) {
  folly::test::TemporaryDirectory state;
  const auto storage = (state.path() / "store").string();
  const auto undrained = (state.path() / "undrained").string();
  {
    OpenrE2eLab lab{makeTopology(storage)};
    lab.start();
    ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kPrimary}, kTimeout));
    ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kPrimary}, kTimeout));
    folly::EventBase evb;
    auto ctrl = connect(evb, lab.controlPort());
    ctrl.sync_setInterfaceMetricIncrement(kPrimaryIf, kIncrement);
    ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kBackup}, kTimeout));
    ctrl.sync_setNodeOverload();
    ASSERT_NO_FATAL_FAILURE(expectRetainedControls(ctrl, /*overloaded=*/true));
    lab.advertisePrefix(kPrimary, kMarker);
    ASSERT_TRUE(lab.awaitProgrammedRoute(kMarker, {kPrimary}, kTimeout));
  }
  {
    OpenrE2eLab lab{makeTopology(storage)};
    lab.startFibServiceObservation();
    lab.start();
    ASSERT_NO_FATAL_FAILURE(expectFirstTargetWrite(lab, kBackupIf));
    ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kBackup}, kTimeout));
    ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kPrimary}, kTimeout));
    folly::EventBase evb;
    auto ctrl = connect(evb, lab.controlPort());
    ASSERT_NO_FATAL_FAILURE(expectRetainedControls(ctrl, /*overloaded=*/true));
  }

  std::ofstream flag{undrained};
  flag.close();
  ASSERT_TRUE(flag);
  OpenrE2eLab lab{makeTopology(storage, undrained)};
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_NO_FATAL_FAILURE(expectFirstTargetWrite(lab, kBackupIf));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kBackup}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControl, {kPrimary}, kTimeout));
  folly::EventBase evb;
  auto ctrl = connect(evb, lab.controlPort());
  ASSERT_NO_FATAL_FAILURE(expectRetainedControls(ctrl, /*overloaded=*/false));

  ctrl.sync_unsetInterfaceMetricIncrement(kPrimaryIf);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kPrimary}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControl, {kPrimary}, 0ms));
}

} // namespace
} // namespace openr::e2e
