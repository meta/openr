/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <atomic>
#include <chrono>
#include <string>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/synchronization/Baton.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/spark_discovery_window/SparkFibObserver.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
constexpr auto kTimeout = 8s;
constexpr char kSubject[] = "subject";
constexpr char kControl[] = "control";
constexpr char kInterface[] = "e2e-dut-1";
constexpr char kOldLocal[] = "fe80::101/64";
constexpr char kNewLocal[] = "fe80::a01/64";
constexpr char kOldNextHop[] = "fe80::201";
constexpr char kNewNextHop[] = "fe80::a02";
constexpr char kTarget[] = "2001:db8:86:1::/64";
constexpr char kHealthy[] = "2001:db8:86:2::/64";
constexpr char kMarker[] = "2001:db8:86:3::/64";

enum class WirePhase {
  INITIAL,
  LOCAL_REPLACE,
  PEER_SIGNAL,
  PEER_HOLD,
  PEER_NEW
};

void
expectDelete(OpenrE2eLab& lab, std::chrono::milliseconds timeout = kTimeout) {
  const auto deadline = SparkTestClock::now() + timeout;
  while (const auto call = nextFibWrite(lab, deadline)) {
    EXPECT_FALSE(mentionsPrefix(*call, kHealthy));
    if (mentionsPrefix(*call, kTarget)) {
      expectSparkFibWrite(*call, "deleteUnicastRoutes");
      EXPECT_EQ(1, call->prefixes.size());
      EXPECT_TRUE(lab.awaitRouteAbsent(kTarget, 0ms));
      return;
    }
  }
  FAIL() << "No route delete while the address change holds negotiation";
}

TEST(SparkAddressReplaceE2ETest, InPlaceReplacementAndPeerSignalUpdateNextHop) {
  std::atomic<WirePhase> phase{WirePhase::INITIAL};
  folly::Baton<> replacementSeen;
  const auto newSource =
      folly::IPAddress::createNetwork(kNewLocal, -1, /*mask=*/false);
  OpenrE2eLab lab{"dut"};
  lab.addPeer(
      kSubject,
      {},
      [&](thrift::SparkHelloPacket& packet) {
        const auto current = phase.load();
        if (auto handshake = packet.handshakeMsg()) {
          if (current == WirePhase::PEER_NEW) {
            handshake->transportAddressV6() = toBinaryAddress(kNewNextHop);
          }
          return current == WirePhase::INITIAL ||
              current == WirePhase::PEER_NEW;
        }
        if (auto hello = packet.helloMsg(); current == WirePhase::PEER_SIGNAL &&
            hello && hello->neighborInfos()->contains("dut")) {
          hello->addressChange() = true;
          phase.store(WirePhase::PEER_HOLD);
        }
        return true;
      },
      [&](const folly::IPAddress& source, const std::string&) {
        if (source == newSource.first && !replacementSeen.ready()) {
          replacementSeen.post();
        }
      });
  lab.addPeer(kControl);
  lab.start();
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
  ASSERT_TRUE(lab.awaitNeighborState(kControl, "ESTABLISHED", kTimeout));
  lab.advertisePrefix(kSubject, kTarget);
  lab.advertisePrefix(kControl, kHealthy);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kSubject}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kHealthy, {kControl}, kTimeout));

  lab.startFibServiceObservation();
  phase.store(WirePhase::LOCAL_REPLACE);
  lab.setInterfaceAddress(kSubject, kNewLocal, /*isPresent=*/true);
  lab.setInterfaceAddress(kSubject, kOldLocal, /*isPresent=*/false);
  ASSERT_NO_FATAL_FAILURE(expectDelete(lab));
  ASSERT_TRUE(replacementSeen.try_wait_for(kTimeout));

  folly::EventBase evb;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", lab.controlPort());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(3000);
  apache::thrift::Client<thrift::OpenrCtrl> ctrl{std::move(channel)};
  thrift::DumpLinksReply links;
  ctrl.sync_getInterfaces(links);
  ASSERT_TRUE(links.interfaceDetails()->contains(kInterface));
  const auto& info = *links.interfaceDetails()->at(kInterface).info();
  EXPECT_TRUE(*info.isUp());
  ASSERT_EQ(1, info.networks()->size());
  EXPECT_EQ(
      newSource.first, toIPAddress(*info.networks()->front().prefixAddress()));

  phase.store(WirePhase::INITIAL);
  lab.restartPeerDiscovery(kSubject);
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab, kTarget, kInterface, kOldNextHop, SparkTestClock::now() + kTimeout));

  phase.store(WirePhase::PEER_SIGNAL);
  ASSERT_NO_FATAL_FAILURE(expectDelete(lab, 24s));
  ASSERT_EQ(WirePhase::PEER_HOLD, phase.load());
  EXPECT_FALSE(lab.awaitNeighborState(kSubject, "ESTABLISHED", 0ms));
  phase.store(WirePhase::PEER_NEW);
  lab.restartPeerDiscovery(kSubject);
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "ESTABLISHED", kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab, kTarget, kInterface, kNewNextHop, SparkTestClock::now() + kTimeout));
  lab.advertisePrefix(kControl, kMarker);
  ASSERT_NO_FATAL_FAILURE(expectSparkRouteAdd(
      lab,
      kMarker,
      "e2e-dut-2",
      "fe80::202",
      SparkTestClock::now() + kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kHealthy, {kControl}, 0ms));
}

} // namespace
} // namespace openr::e2e
