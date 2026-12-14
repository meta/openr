/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <initializer_list>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>
#include <openr/tests/e2e/TopologyConnections.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;

constexpr auto kConvergence = 20s;
constexpr auto kDiscoveryWindow = 5s;
constexpr auto kRpcTimeout = 5000ms;
constexpr auto kOpenrClient = static_cast<int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "rb001-01.tst1";
constexpr char kArea[] = "rb_rb_plane001";
constexpr char kHealthyOrigin[] = "rb001-04.tst1";
constexpr char kProvisioningLink[] = "provisioning";
constexpr char kProvisioningExclude[] = "^fboss10$";
constexpr char kProvisioningLocal[] = "fe80::21/64";
constexpr char kAdjKey[] = "adj:rb001-01.tst1";
constexpr char kTarget[] = "2001:db8:7500::1/128";
constexpr char kMarker[] = "2001:db8:7500::2/128";

struct Hop {
  const char* peer;
  const char* interfaceName;
  const char* address;
};
constexpr Hop kHealthy{"rb001-02.tst1", "fboss100", "fe80::12"};
constexpr Hop kProvisioning{"rb001-03.tst1", "fboss10", "fe80::22"};

enum class Admission { ALLOW, EXCLUDE };

std::vector<std::string>
excludeRegexes(Admission admission) {
  if (admission == Admission::EXCLUDE) {
    return {kProvisioningExclude};
  }
  return {};
}

LinkOptions
rbLink(const Hop& hop, const char* dutAddress) {
  LinkOptions link;
  link.area = kArea;
  link.first.interfaceName = hop.interfaceName;
  link.first.addresses = {
      folly::IPAddress::createNetwork(dutAddress, -1, /*mask=*/false)};
  link.second.addresses = {folly::IPAddress::createNetwork(
      std::string{hop.address} + "/64", -1, /*mask=*/false)};
  return link;
}

Topology
makeTopology(Admission admission) {
  NodeOptions dut;
  dut.areas = {kArea};
  dut.customizeConfig = [admission](thrift::OpenrConfig& config) {
    config.enable_v4() = false;
    auto& lm = *config.link_monitor_config();
    lm.use_rtt_metric() = false;
    lm.static_interface_metrics() =
        std::vector<thrift::InterfaceMetricStatic>{};
    /*
     * D109510409 and D110150925 define the RB compiler output: an exact
     * interface exclude in every area for a configured L3 link with no global
     * IPv6 address. The lab supplies the rendered config at startup.
     */
    for (auto& area : *config.areas()) {
      area.exclude_interface_regexes() = excludeRegexes(admission);
    }
  };
  NodeOptions peer;
  peer.areas = {kArea};
  auto candidate = rbLink(kProvisioning, kProvisioningLocal);
  candidate.name = kProvisioningLink;
  auto provisioning = makeLink(kDut, kProvisioning.peer, 0, candidate);
  provisioning.operational = false;
  LinkOptions transit;
  transit.area = kArea;
  return TopologyBuilder{"rbb-provisioning"}
      .realNode(kDut, dut)
      .syntheticNode(kHealthy.peer, peer)
      .syntheticNode(kHealthyOrigin, peer)
      .syntheticNode(kProvisioning.peer, peer)
      .link(kDut, kHealthy.peer, rbLink(kHealthy, "fe80::11/64"))
      .link(kHealthy.peer, kHealthyOrigin, transit)
      .link(std::move(provisioning))
      .prefix(kHealthyOrigin, kTarget)
      .prefix(kProvisioning.peer, kTarget)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& eventBase, uint16_t port) {
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(
          &eventBase, "::1", port, kRpcTimeout.count()));
  channel->setTimeout(kRpcTimeout.count());
  return channel;
}

class PublicState final {
 public:
  explicit PublicState(uint16_t port) : client_{connect(eventBase_, port)} {}

  void
  expectProfile(Admission admission) {
    thrift::OpenrConfig config;
    client_.sync_getRunningConfigThrift(config);
    EXPECT_FALSE(*config.enable_v4());
    EXPECT_FALSE(*config.link_monitor_config()->use_rtt_metric());
    EXPECT_TRUE(
        config.link_monitor_config()->static_interface_metrics()->empty());
    ASSERT_EQ(1, config.areas()->size());
    const auto& area = config.areas()->front();
    EXPECT_EQ(kArea, *area.area_id());
    EXPECT_EQ(excludeRegexes(admission), *area.exclude_interface_regexes());
    EXPECT_EQ(
        (std::vector<std::string>{"^fboss100$", "^fboss10$"}),
        *area.include_interface_regexes());
  }

  void
  expectProvisioningCarrierAndAddress() {
    thrift::DumpLinksReply links;
    client_.sync_getInterfaces(links);
    const auto it = links.interfaceDetails()->find(kProvisioning.interfaceName);
    ASSERT_NE(links.interfaceDetails()->end(), it);
    const auto& interface = *it->second.info();
    EXPECT_TRUE(*interface.isUp());
    const auto expected = toIpPrefix(
        folly::IPAddress::createNetwork(
            kProvisioningLocal, -1, /*mask=*/false));
    EXPECT_EQ(std::vector<thrift::IpPrefix>{expected}, *interface.networks());
  }

  void
  expectAdjacencies(std::initializer_list<Hop> expected) {
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(publication, {kAdjKey}, kArea);
    ASSERT_EQ(kArea, *publication.area());
    const auto it = publication.keyVals()->find(kAdjKey);
    ASSERT_NE(publication.keyVals()->end(), it);
    const auto& value = it->second;
    EXPECT_EQ(kDut, *value.originatorId());
    EXPECT_GT(*value.version(), 0);
    ASSERT_TRUE(value.value().has_value());
    const auto db = apache::thrift::CompactSerializer::deserialize<
        thrift::AdjacencyDatabase>(*value.value());
    EXPECT_EQ(kDut, *db.thisNodeName());
    EXPECT_EQ(kArea, *db.area());
    ASSERT_EQ(expected.size(), db.adjacencies()->size());
    for (const auto& hop : expected) {
      SCOPED_TRACE(hop.peer);
      const auto adj =
          std::ranges::find_if(*db.adjacencies(), [&](const auto& a) {
            return *a.otherNodeName() == hop.peer;
          });
      ASSERT_NE(db.adjacencies()->end(), adj);
      EXPECT_EQ(hop.interfaceName, *adj->ifName());
      EXPECT_EQ(folly::IPAddress{hop.address}, toIPAddress(*adj->nextHopV6()));
      EXPECT_EQ(1, *adj->metric());
      EXPECT_EQ(0, *adj->rtt());
      EXPECT_FALSE(*adj->isOverloaded());
    }
  }

 private:
  folly::EventBase eventBase_;
  CtrlClient client_;
};

bool
matchesNextHop(const thrift::UnicastRoute& route, const Hop& hop) {
  if (route.nextHops()->size() != 1) {
    return false;
  }
  const auto& address = *route.nextHops()->front().address();
  return address.ifName().value_or("") == hop.interfaceName &&
      toIPAddress(address) == folly::IPAddress{hop.address};
}

void
expectFibWritesThroughMarker(OpenrE2eLab& lab, Admission admission) {
  const auto target = folly::IPAddress::createNetwork(kTarget);
  const auto marker = folly::IPAddress::createNetwork(kMarker);
  const auto deadline = Clock::now() + kConvergence;
  bool sawPreferredWrite = false;
  for (;;) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    ASSERT_GT(remaining, 0ms) << "Missing fresh marker write";
    const auto call = lab.awaitFibServiceCall(remaining);
    ASSERT_TRUE(call) << "Missing fresh marker write";
    bool sawMarker = false;
    for (const auto& route : call->routes) {
      SCOPED_TRACE(call->method);
      if (admission == Admission::EXCLUDE) {
        for (const auto& nextHop : *route.nextHops()) {
          EXPECT_NE(
              kProvisioning.interfaceName,
              nextHop.address()->ifName().value_or(""));
          EXPECT_NE(
              folly::IPAddress{kProvisioning.address},
              toIPAddress(*nextHop.address()));
        }
      }
      const auto prefix = toIPNetwork(*route.dest());
      if (prefix == target && matchesNextHop(route, kProvisioning)) {
        EXPECT_EQ(kOpenrClient, call->clientId);
        EXPECT_TRUE(call->accepted);
        sawPreferredWrite = true;
      }
      if (prefix == marker) {
        EXPECT_EQ(kOpenrClient, call->clientId);
        EXPECT_TRUE(call->accepted);
        EXPECT_TRUE(matchesNextHop(route, kHealthy));
        sawMarker = true;
      }
    }
    if (sawMarker) {
      EXPECT_EQ(admission == Admission::ALLOW, sawPreferredWrite);
      return;
    }
  }
}

void
startWithHealthyPath(OpenrE2eLab& lab) {
  lab.start();
  lab.setInterfaceAddress(
      kHealthy.peer, "2001:db8:75ff::1/127", /*isPresent=*/true);
  ASSERT_TRUE(lab.awaitAdjacency(kHealthy.peer, /*isUp=*/true, kConvergence));
  ASSERT_TRUE(lab.awaitProgrammedRoute(kTarget, {kHealthy.peer}, kConvergence));
  ASSERT_TRUE(lab.awaitRouteAbsent(kMarker, 0ms));
  lab.startFibServiceObservation();
}

TEST(RbbProvisioningE2ETest, AllowedLinkLocalPathWinsOnCarrierUp) {
  OpenrE2eLab lab{makeTopology(Admission::ALLOW)};
  ASSERT_NO_FATAL_FAILURE(startWithHealthyPath(lab));
  PublicState state{lab.controlPort()};
  ASSERT_NO_FATAL_FAILURE(state.expectProfile(Admission::ALLOW));

  lab.setLinkState(kProvisioningLink, /*isUp=*/true);
  ASSERT_TRUE(
      lab.awaitAdjacency(kProvisioning.peer, /*isUp=*/true, kConvergence));
  ASSERT_TRUE(
      lab.awaitProgrammedRoute(kTarget, {kProvisioning.peer}, kConvergence));
  ASSERT_NO_FATAL_FAILURE(state.expectProvisioningCarrierAndAddress());
  ASSERT_NO_FATAL_FAILURE(state.expectAdjacencies({kHealthy, kProvisioning}));

  lab.advertisePrefix(kHealthy.peer, kMarker);
  expectFibWritesThroughMarker(lab, Admission::ALLOW);
}

TEST(RbbProvisioningE2ETest, ExcludesLinkLocalPathFromFibOnCarrierUp) {
  OpenrE2eLab lab{makeTopology(Admission::EXCLUDE)};
  ASSERT_NO_FATAL_FAILURE(startWithHealthyPath(lab));
  PublicState state{lab.controlPort()};
  ASSERT_NO_FATAL_FAILURE(state.expectProfile(Admission::EXCLUDE));

  lab.setLinkState(kProvisioningLink, /*isUp=*/true);
  /* The rejection window spans several of the lab's one-second Spark hellos. */
  EXPECT_FALSE(
      lab.awaitAdjacency(kProvisioning.peer, /*isUp=*/true, kDiscoveryWindow));
  ASSERT_TRUE(lab.awaitNeighborState(kProvisioning.peer, "", kConvergence));

  lab.advertisePrefix(kHealthy.peer, kMarker);
  ASSERT_NO_FATAL_FAILURE(
      expectFibWritesThroughMarker(lab, Admission::EXCLUDE));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kTarget, {kHealthy.peer}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kMarker, {kHealthy.peer}, 0ms));
  state.expectAdjacencies({kHealthy});
}

} // namespace
} // namespace openr::e2e
