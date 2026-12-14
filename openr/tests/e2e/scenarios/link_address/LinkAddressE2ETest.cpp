/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <memory>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include <gtest/gtest.h>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

constexpr char kDut[] = "dut";
constexpr char kEdge[] = "edge";
constexpr char kWatchA[] = "watch-a";
constexpr char kWatchB[] = "watch-b";
constexpr char kA[] = "area-a";
constexpr char kB[] = "area-b";
constexpr char kEdgeLink[] = "edge-link";
constexpr char kEdgeIf[] = "redistribute-edge";
constexpr char kLocalV6[] = "fe80::a1/64";
constexpr char kAddress[] = "2001:db8:97:10::abcd/64";
constexpr char kSubnet[] = "2001:db8:97:10::/64";
constexpr char kNewAddress[] = "2001:db8:97:20::beef/64";
constexpr char kNewSubnet[] = "2001:db8:97:20::/64";
constexpr char kControlPrefix[] = "2001:db8:99::/64";
constexpr char kRemotePrefix[] = "2001:db8:98::/64";
constexpr std::chrono::seconds kTimeout{35};
constexpr std::chrono::milliseconds kSnapshot{0};
constexpr int kRpcTimeoutMs{5000};

Topology
makeTopology() {
  NodeOptions router;
  router.areas = {kA, kB};
  router.customizeConfig = [](thrift::OpenrConfig& config) {
    for (auto& area : *config.areas()) {
      if (*area.area_id() == kA) {
        area.redistribute_interface_regexes() = {"^redistribute-edge$"};
      }
    }
  };
  NodeOptions peerA;
  peerA.areas = {kA};
  NodeOptions peerB;
  peerB.areas = {kB};

  LinkOptions edge;
  edge.name = kEdgeLink;
  edge.area = kA;
  edge.first.interfaceName = kEdgeIf;
  edge.first.addresses = {
      folly::IPAddress::createNetwork(kLocalV6, -1, /*mask=*/false)};
  edge.second.addresses = {
      folly::IPAddress::createNetwork("fe80::a2/64", -1, /*mask=*/false)};
  LinkOptions areaA;
  areaA.area = kA;
  LinkOptions areaB;
  areaB.area = kB;
  return TopologyBuilder{"netlink-address-lifecycle"}
      .realNode(kDut, router)
      .syntheticNode(kEdge, peerA)
      .syntheticNode(kWatchA, peerA)
      .syntheticNode(kWatchB, peerB)
      .link(kDut, kEdge, edge)
      .link(kDut, kWatchA, areaA)
      .link(kDut, kWatchB, areaB)
      .build();
}

class LinkAddressE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    for (const auto* peer : {kEdge, kWatchA, kWatchB}) {
      ASSERT_TRUE(lab_.awaitAdjacency(peer, /*isUp=*/true, kTimeout)) << peer;
    }
    auto socket = folly::AsyncSocket::newSocket(
        &evb_, "::1", lab_.controlPort(), kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    ctrl_ = std::make_unique<CtrlClient>(std::move(channel));
  }

  void
  expectInterfaceAddress(const char* address, bool carrierUp, bool present) {
    thrift::DumpLinksReply response;
    ctrl_->sync_getInterfaces(response);
    ASSERT_TRUE(response.interfaceDetails()->contains(kEdgeIf));
    const auto& info = *response.interfaceDetails()->at(kEdgeIf).info();
    EXPECT_EQ(carrierUp, *info.isUp());
    const auto network =
        folly::IPAddress::createNetwork(address, -1, /*mask=*/false);
    const bool hasAddress =
        std::ranges::any_of(*info.networks(), [&](const auto& p) {
          return toIPAddress(*p.prefixAddress()) == network.first &&
              *p.prefixLength() == network.second;
        });
    EXPECT_EQ(present, hasAddress) << address;
  }

  void
  expectLocalSubnet(const char* prefix) {
    ASSERT_TRUE(
        lab_.awaitPeerPrefix(kWatchA, prefix, /*isAdvertised=*/true, kTimeout));
    const auto key = prefixKey(prefix);
    const auto publication = read(kA, {key});
    ASSERT_TRUE(publication.keyVals()->contains(key)) << key;
    const auto& value = publication.keyVals()->at(key);
    ASSERT_TRUE(value.value().has_value());
    const auto database =
        apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
            *value.value());
    EXPECT_FALSE(*database.deletePrefix());
    ASSERT_EQ(1, database.prefixEntries()->size());
    const auto& entry = database.prefixEntries()->front();
    EXPECT_EQ(
        folly::IPAddress::createNetwork(prefix), toIPNetwork(*entry.prefix()));
    EXPECT_EQ(thrift::PrefixType::LOOPBACK, *entry.type());
    EXPECT_EQ(
        (std::set<std::string>{"INTERFACE_SUBNET", "dut:redistribute-edge"}),
        *entry.tags());
    EXPECT_TRUE(entry.area_stack()->empty());
  }

  void
  expectNoLocalSubnet(const char* area, const char* prefix) {
    EXPECT_TRUE(read(area, {prefixKey(prefix)}).keyVals()->empty())
        << area << ": " << prefix;
  }

  static std::string
  prefixKey(const char* prefix) {
    return std::string{"prefix:"} + kDut + ":[" + prefix + "]";
  }

  thrift::Publication
  read(const char* area, const std::vector<std::string>& keys) {
    thrift::Publication publication;
    ctrl_->sync_getKvStoreKeyValsArea(publication, keys, area);
    return publication;
  }

  OpenrE2eLab lab_{makeTopology()};

 private:
  using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
  folly::EventBase evb_;
  std::unique_ptr<CtrlClient> ctrl_;
};

TEST_F(LinkAddressE2ETest, RedistributesMaskedGlobalSubnetOnlyInSelectedArea) {
  constexpr char kSecondLinkLocal[] = "fe80::a3/64";
  lab_.setInterfaceAddress(kEdge, kSecondLinkLocal, /*isPresent=*/true);
  lab_.setInterfaceAddress(kEdge, "192.0.2.130/27", /*isPresent=*/true);
  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/true);
  ASSERT_NO_FATAL_FAILURE(expectLocalSubnet(kSubnet));
  EXPECT_TRUE(lab_.awaitAdjacency(kEdge, /*isUp=*/true, kSnapshot));

  lab_.advertiseLocalPrefix(kControlPrefix);
  ASSERT_TRUE(lab_.awaitPeerPrefix(
      kWatchB, kControlPrefix, /*isAdvertised=*/true, kTimeout));
  expectNoLocalSubnet(kB, kSubnet);
  expectNoLocalSubnet(kA, "fe80::/64");
  expectNoLocalSubnet(kA, "192.0.2.128/27");
  EXPECT_TRUE(lab_.awaitRouteAbsent(kSubnet, kSnapshot));

  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/false);
  ASSERT_TRUE(
      lab_.awaitPeerPrefix(kWatchA, kSubnet, /*isAdvertised=*/false, kTimeout));
  expectInterfaceAddress(kAddress, /*carrierUp=*/true, /*present=*/false);
  EXPECT_TRUE(lab_.awaitAdjacency(kEdge, /*isUp=*/true, kSnapshot));
  EXPECT_TRUE(lab_.awaitPeerPrefix(
      kWatchB, kControlPrefix, /*isAdvertised=*/true, kSnapshot));

  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/true);
  expectLocalSubnet(kSubnet);
}

TEST_F(LinkAddressE2ETest, CarrierRecoveryExportsOnlyCurrentAddress) {
  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/true);
  ASSERT_NO_FATAL_FAILURE(expectLocalSubnet(kSubnet));
  lab_.advertiseLocalPrefix(kControlPrefix);
  ASSERT_TRUE(lab_.awaitPeerPrefix(
      kWatchA, kControlPrefix, /*isAdvertised=*/true, kTimeout));

  lab_.setLinkState(kEdgeLink, /*isUp=*/false);
  ASSERT_TRUE(
      lab_.awaitPeerPrefix(kWatchA, kSubnet, /*isAdvertised=*/false, kTimeout));
  expectInterfaceAddress(kAddress, /*carrierUp=*/false, /*present=*/true);
  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/false);
  lab_.setInterfaceAddress(kEdge, kNewAddress, /*isPresent=*/true);
  EXPECT_FALSE(lab_.awaitPeerPrefix(
      kWatchA,
      kNewSubnet,
      /*isAdvertised=*/true,
      std::chrono::milliseconds{300}));

  lab_.setLinkState(kEdgeLink, /*isUp=*/true);
  ASSERT_NO_FATAL_FAILURE(expectLocalSubnet(kNewSubnet));
  expectInterfaceAddress(kNewAddress, /*carrierUp=*/true, /*present=*/true);
  expectInterfaceAddress(kAddress, /*carrierUp=*/true, /*present=*/false);
  EXPECT_TRUE(lab_.awaitPeerPrefix(
      kWatchA, kSubnet, /*isAdvertised=*/false, kSnapshot));
  EXPECT_TRUE(lab_.awaitPeerPrefix(
      kWatchA, kControlPrefix, /*isAdvertised=*/true, kSnapshot));
}

TEST_F(LinkAddressE2ETest, SharedSubnetWithdrawsOnlyWhenLastAddressIsRemoved) {
  constexpr char kSiblingAddress[] = "2001:db8:97:10::fedc/64";
  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/true);
  lab_.setInterfaceAddress(kEdge, kSiblingAddress, /*isPresent=*/true);
  lab_.setInterfaceAddress(kEdge, kNewAddress, /*isPresent=*/true);
  ASSERT_NO_FATAL_FAILURE(expectLocalSubnet(kNewSubnet));
  ASSERT_NO_FATAL_FAILURE(expectLocalSubnet(kSubnet));

  lab_.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/false);
  EXPECT_FALSE(lab_.awaitPeerPrefix(
      kWatchA,
      kSubnet,
      /*isAdvertised=*/false,
      std::chrono::milliseconds{300}));
  expectInterfaceAddress(kAddress, /*carrierUp=*/true, /*present=*/false);
  expectInterfaceAddress(kSiblingAddress, /*carrierUp=*/true, /*present=*/true);

  lab_.setInterfaceAddress(kEdge, kSiblingAddress, /*isPresent=*/false);
  ASSERT_TRUE(
      lab_.awaitPeerPrefix(kWatchA, kSubnet, /*isAdvertised=*/false, kTimeout));
  EXPECT_TRUE(lab_.awaitPeerPrefix(
      kWatchA, kNewSubnet, /*isAdvertised=*/true, kSnapshot));
}

TEST_F(
    LinkAddressE2ETest,
    RemovingSoleLinkLocalAddressWithdrawsRouteWithCarrierUp) {
  lab_.advertisePrefix(kEdge, kRemotePrefix);
  lab_.advertisePrefix(kWatchB, kControlPrefix);
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kRemotePrefix, {kEdge}, kTimeout));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kControlPrefix, {kWatchB}, kTimeout));
  expectInterfaceAddress(kLocalV6, /*carrierUp=*/true, /*present=*/true);

  lab_.setInterfaceAddress(kEdge, kLocalV6, /*isPresent=*/false);
  ASSERT_TRUE(lab_.awaitNeighborState(kEdge, "", kTimeout));
  ASSERT_TRUE(lab_.awaitRouteAbsent(kRemotePrefix, kTimeout));
  expectInterfaceAddress(kLocalV6, /*carrierUp=*/true, /*present=*/false);
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControlPrefix, {kWatchB}, kSnapshot));

  lab_.setInterfaceAddress(kEdge, kLocalV6, /*isPresent=*/true);
  lab_.restartPeerDiscovery(kEdge);
  ASSERT_TRUE(lab_.awaitAdjacency(kEdge, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kRemotePrefix, {kEdge}, kTimeout));
  expectInterfaceAddress(kLocalV6, /*carrierUp=*/true, /*present=*/true);
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kControlPrefix, {kWatchB}, kSnapshot));
}

TEST(LinkSnapshotE2ETest, RetryReconcilesMissedAddressReplacement) {
  OpenrE2eLab lab{makeTopology()};
  lab.failNetlinkLinkDumps();
  lab.start();
  ASSERT_TRUE(lab.awaitAdjacency(kWatchA, /*isUp=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitAdjacency(kEdge, /*isUp=*/true, kTimeout));
  lab.setInterfaceAddress(kEdge, kAddress, /*isPresent=*/true);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kWatchA, kSubnet, /*isAdvertised=*/true, kTimeout));
  ASSERT_TRUE(lab.awaitNetlinkLinkDumpFailure(kTimeout));

  lab.advertisePrefix(kWatchA, kRemotePrefix);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kRemotePrefix, {kWatchA}, kTimeout));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kWatchA, kSubnet, /*isAdvertised=*/true, kSnapshot));
  EXPECT_FALSE(lab.awaitPeerPrefix(
      kWatchA, kNewSubnet, /*isAdvertised=*/true, kSnapshot));

  lab.restoreNetlinkDumpWithAddressReplacement(kEdge, kAddress, kNewAddress);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kWatchA, kSubnet, /*isAdvertised=*/false, kTimeout));
  ASSERT_TRUE(lab.awaitPeerPrefix(
      kWatchA, kNewSubnet, /*isAdvertised=*/true, kTimeout));
  EXPECT_TRUE(lab.awaitAdjacency(kEdge, /*isUp=*/true, kSnapshot));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kRemotePrefix, {kWatchA}, kSnapshot));
}

} // namespace
} // namespace openr::e2e
