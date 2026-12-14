/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <limits>
#include <optional>
#include <set>
#include <string>
#include <string_view>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;

constexpr char kDut[] = "dut";
constexpr char kArea[] = "0";
constexpr char kSubject[] = "silent-spine";
constexpr char kControl[] = "healthy-spine";
constexpr char kSubjectIf[] = "e2e-dut-1";
constexpr char kSubjectAddress[] = "fe80::201";
constexpr char kKept[] = "2001:db8:91:1::/64";
constexpr char kWithdrawn[] = "2001:db8:91:2::/64";
constexpr char kNew[] = "2001:db8:91:3::/64";
constexpr char kControlRoute[] = "2001:db8:91:4::/64";
constexpr char kControlMarker[] = "2001:db8:91:5::/64";
constexpr char kPeerSyncMarker[] = "2001:db8:91:6::/64";
constexpr auto kTimeout = 30s;
constexpr auto kHeartbeatHold = 18s;
constexpr auto kGracefulHold = 22s;
constexpr auto kFibClient = static_cast<int16_t>(thrift::FibClient::OPENR);

void
configure(thrift::OpenrConfig& config) {
  config.spark_config()->hold_time_s() = kHeartbeatHold.count();
  config.spark_config()->graceful_restart_time_s() = kGracefulHold.count();
  config.enable_rib_policy() = false;
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  constexpr int kRpcTimeoutMs = 5000;
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

std::optional<thrift::Value>
readPrefix(KvClient& client, const char* prefix) {
  const auto key = PrefixKey(kSubject, toIPNetwork(toIpPrefix(prefix)), kArea)
                       .getPrefixKeyV2();
  thrift::Publication reply;
  client.sync_getKvStoreKeyValsArea(reply, {key}, kArea);
  const auto it = reply.keyVals()->find(key);
  if (it == reply.keyVals()->end()) {
    return std::nullopt;
  }
  EXPECT_EQ(kSubject, *it->second.originatorId());
  return it->second;
}

void
expectPrefix(KvClient& client, const char* prefix, bool withdrawn) {
  const auto value = readPrefix(client, prefix);
  ASSERT_TRUE(value && value->value().has_value()) << prefix;
  apache::thrift::CompactSerializer serializer;
  const auto db =
      readThriftObjStr<thrift::PrefixDatabase>(*value->value(), serializer);
  EXPECT_EQ(kSubject, *db.thisNodeName());
  EXPECT_EQ(withdrawn, *db.deletePrefix());
  ASSERT_EQ(1, db.prefixEntries()->size());
  EXPECT_EQ(toIpPrefix(prefix), *db.prefixEntries()->front().prefix());
}

thrift::PeersMap
readPeers(KvClient& kv) {
  thrift::PeersMap peers;
  kv.sync_getKvStorePeersArea(peers, kArea);
  return peers;
}

bool
expectedPeer(const thrift::PeersMap& peers, const char* name) {
  const auto it = peers.find(name);
  return it != peers.end() &&
      *it->second.state() == thrift::KvStorePeerState::INITIALIZED;
}

void
expectCarrierUp(CtrlClient& ctrl) {
  thrift::DumpLinksReply interfaceDb;
  ctrl.sync_getInterfaces(interfaceDb);
  const auto it = interfaceDb.interfaceDetails()->find(kSubjectIf);
  ASSERT_NE(interfaceDb.interfaceDetails()->end(), it);
  EXPECT_TRUE(*it->second.info()->isUp());
  EXPECT_EQ(1, it->second.info()->networks()->size());
}

bool
mentions(const std::vector<std::string>& prefixes, std::string_view prefix) {
  return std::ranges::find(prefixes, prefix) != prefixes.end();
}

std::optional<OpenrE2eLab::FibServiceCall>
nextCall(OpenrE2eLab& lab, Clock::time_point deadline) {
  const auto remaining =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  return remaining > 0ms ? lab.awaitFibServiceCall(remaining) : std::nullopt;
}

void
expectWithdrawal(OpenrE2eLab& lab) {
  std::set<std::string> removed;
  const auto deadline = Clock::now() + kTimeout;
  while (removed.size() < 2) {
    const auto call = nextCall(lab, deadline);
    ASSERT_TRUE(call) << "Both silent-peer routes must be withdrawn";
    EXPECT_FALSE(mentions(call->prefixes, kControlRoute));
    for (const auto& prefix : call->prefixes) {
      if (prefix == kKept || prefix == kWithdrawn) {
        EXPECT_EQ(kFibClient, call->clientId);
        EXPECT_EQ("deleteUnicastRoutes", call->method);
        EXPECT_TRUE(call->accepted);
        removed.insert(prefix);
      }
    }
  }
}

void
expectIsolationUntilMarker(OpenrE2eLab& lab) {
  const auto deadline = Clock::now() + kTimeout;
  while (const auto call = nextCall(lab, deadline)) {
    EXPECT_FALSE(mentions(call->prefixes, kKept));
    EXPECT_FALSE(mentions(call->prefixes, kWithdrawn));
    EXPECT_FALSE(mentions(call->prefixes, kNew));
    if (mentions(call->acceptedPrefixes, kControlMarker)) {
      EXPECT_EQ(kFibClient, call->clientId);
      EXPECT_EQ("addUnicastRoutes", call->method);
      EXPECT_TRUE(call->accepted);
      return;
    }
  }
  FAIL() << "The independent peer did not program its fresh marker";
}

void
expectRestoredRoutes(OpenrE2eLab& lab) {
  std::set<std::string> installed;
  const auto deadline = Clock::now() + kTimeout;
  while (installed.size() < 2) {
    const auto call = nextCall(lab, deadline);
    ASSERT_TRUE(call) << "The retained and the new route must both install";
    EXPECT_FALSE(mentions(call->prefixes, kWithdrawn));
    EXPECT_FALSE(mentions(call->prefixes, kControlRoute));
    for (const auto& route : call->routes) {
      const auto cidr = toIPNetwork(*route.dest());
      if (cidr != toIPNetwork(toIpPrefix(kKept)) &&
          cidr != toIPNetwork(toIpPrefix(kNew))) {
        continue;
      }
      EXPECT_EQ(kFibClient, call->clientId);
      EXPECT_EQ("addUnicastRoutes", call->method);
      EXPECT_TRUE(call->accepted);
      ASSERT_EQ(1, route.nextHops()->size());
      const auto& nextHop = *route.nextHops()->front().address();
      EXPECT_EQ(kSubjectIf, nextHop.ifName().value_or(""));
      EXPECT_EQ(kSubjectAddress, toIPAddress(nextHop).str());
      installed.insert(folly::IPAddress::networkToString(cidr));
    }
  }
}

TEST(SparkHeartbeatLossE2ETest, SilentPeerExpiresAndRestoresOnlyCurrentRoutes) {
  OpenrE2eLab lab{kDut, configure};
  lab.addPeer(kSubject);
  lab.addPeer(kControl);
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kSubject, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kControl, /*isUp=*/true, kTimeout));
  lab.advertisePrefix(kSubject, kKept);
  lab.advertisePrefix(kSubject, kWithdrawn);
  lab.advertisePrefix(kControl, kControlRoute);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kKept, {kSubject}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kWithdrawn, {kSubject}, kTimeout));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kControlRoute, {kControl}, kTimeout));
  lab.advertiseLocalPrefix(kPeerSyncMarker);
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kSubject, kPeerSyncMarker, /*isAdvertised=*/true, kTimeout));

  folly::EventBase evb;
  KvClient dutKv{connect(evb, lab.controlPort())};
  CtrlClient control{connect(evb, lab.controlPort())};
  const auto before = readPeers(dutKv);
  ASSERT_TRUE(expectedPeer(before, kSubject));
  const auto& peerSpec = before.at(kSubject);
  ASSERT_EQ("::1", *peerSpec.peerAddr());
  ASSERT_GT(*peerSpec.ctrlPort(), 0);
  ASSERT_LE(*peerSpec.ctrlPort(), std::numeric_limits<std::uint16_t>::max());
  KvClient peerKv{
      connect(evb, static_cast<std::uint16_t>(*peerSpec.ctrlPort()))};
  ASSERT_NO_FATAL_FAILURE(expectCarrierUp(control));
  ASSERT_NO_FATAL_FAILURE(expectPrefix(peerKv, kKept, /*withdrawn=*/false));

  lab.startFibServiceObservation();
  lab.setPeerSparkAvailable(kSubject, /*available=*/false);
  ASSERT_TRUE(lab.awaitNeighborState(kSubject, "", kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectWithdrawal(lab));
  ASSERT_NO_FATAL_FAILURE(expectCarrierUp(control));
  EXPECT_TRUE(lab.awaitRouteAbsent(kKept, kTimeout));
  EXPECT_TRUE(lab.awaitRouteAbsent(kWithdrawn, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControlRoute, {kControl}, kTimeout));
  EXPECT_TRUE(lab.awaitAdjacency(kControl, /*isUp=*/true, kTimeout));

  ASSERT_NO_FATAL_FAILURE(expectPrefix(peerKv, kKept, /*withdrawn=*/false));
  ASSERT_NO_FATAL_FAILURE(expectPrefix(dutKv, kKept, /*withdrawn=*/false));
  lab.withdrawPrefix(kSubject, kWithdrawn);
  lab.advertisePrefix(kSubject, kNew);
  ASSERT_NO_FATAL_FAILURE(expectPrefix(dutKv, kWithdrawn, /*withdrawn=*/true));
  ASSERT_NO_FATAL_FAILURE(expectPrefix(dutKv, kNew, /*withdrawn=*/false));
  lab.advertisePrefix(kControl, kControlMarker);
  ASSERT_NO_FATAL_FAILURE(expectIsolationUntilMarker(lab));
  EXPECT_TRUE(lab.awaitRouteAbsent(kNew, 0ms));
  EXPECT_TRUE(lab.awaitRouteAbsent(kWithdrawn, 0ms));
  const auto isolated = readPeers(dutKv);
  EXPECT_FALSE(isolated.contains(kSubject));
  EXPECT_TRUE(expectedPeer(isolated, kControl));

  lab.setPeerSparkAvailable(kSubject, /*available=*/true);
  ASSERT_TRUE(lab.awaitAdjacency(kSubject, /*isUp=*/true, kTimeout));
  ASSERT_NO_FATAL_FAILURE(expectRestoredRoutes(lab));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kKept, {kSubject}, kTimeout));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kNew, {kSubject}, kTimeout));
  EXPECT_TRUE(lab.awaitRouteAbsent(kWithdrawn, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControlRoute, {kControl}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kControlMarker, {kControl}, 0ms));
  EXPECT_NO_FATAL_FAILURE(expectCarrierUp(control));
}

} // namespace
} // namespace openr::e2e
