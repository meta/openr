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
#include <optional>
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

#include <configerator/structs/neteng/config/gen-cpp2/routing_policy_types.h>
#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

namespace policy = neteng::config::routing_policy;
using Clock = std::chrono::steady_clock;
constexpr auto kTimeout = std::chrono::seconds{25};
constexpr auto kObserve = std::chrono::milliseconds{250};
constexpr auto kSnapshot = std::chrono::milliseconds::zero();
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kRb[] = "rb001-01.qzk1";
constexpr char kLoop[] = "2001:db8:100::1/128";
constexpr char kLocator[] = "2001:db8:100::/48";
constexpr char kAggregate[] = "2001:db8::/32";
constexpr char kLive[] = "65446:30";
constexpr char kLoopTag[] = "65525:8004";
constexpr char kLocatorTag[] = "65525:8001";
constexpr char kAggregateTag[] = "65525:8002";

struct AreaPeer {
  const char* area;
  const char* node;
  const char* importPolicy;
  const char* rbInterface;
};

constexpr AreaPeer kPlane{
    "rb_rb_plane001", "rb001-02.qzk1", "PROPAGATE_RB_RB_RB_PLANE", "rb-plane"};
constexpr AreaPeer kFadu{
    "rb_fadu_mesh001",
    "fa001-du009.eag1",
    "PROPAGATE_RB_RB_FADU_MESH",
    "rb-fadu"};
constexpr AreaPeer kXsw{
    "rb_xsw_mesh001", "xsw001.x001.qzk1", "PROPAGATE_RB_RB_XSW_MESH", "rb-xsw"};

struct HopTag {
  const char* name;
  const char* value;
};

// Tags from neteng/fboss/coop/openr_policy/ibn_openr_policy_default_ring.
constexpr HopTag kPlaneRg{"PATH_COMMUNITY_RB_RB_PLANE_RG_HOP1", "65441:30401"};
constexpr HopTag kFaduRa{"PATH_COMMUNITY_RB_FADU_MESH_RA_HOP1", "65441:30017"};
constexpr HopTag kFaduRb{"PATH_COMMUNITY_RB_FADU_MESH_RB_HOP1", "65441:30081"};
constexpr HopTag kFaduRc{"PATH_COMMUNITY_RB_FADU_MESH_RC_HOP1", "65441:30145"};
constexpr HopTag kXswRd{"PATH_COMMUNITY_RB_XSW_MESH_RD_HOP1", "65441:30209"};
constexpr HopTag kXswRe{"PATH_COMMUNITY_RB_XSW_MESH_RE_HOP1", "65441:30273"};
constexpr HopTag kXswRf{"PATH_COMMUNITY_RB_XSW_MESH_RF_HOP1", "65441:30337"};

void
addFirstHopFilter(
    policy::OpenrTags& tags,
    policy::Filters& filters,
    const AreaPeer& area,
    std::initializer_list<HopTag> paths) {
  std::vector<std::string> names;
  for (const auto& path : paths) {
    policy::OpenrTag definition;
    definition.tagSet() = {path.value};
    tags.objects()->emplace(path.name, std::move(definition));
    names.emplace_back(path.name);
  }
  policy::FilterCriteria criterion;
  criterion.openrTags() = std::move(names);
  criterion.condition() = "matchAny";
  criterion.condition_id() = policy::RuleCondition::matchAny;
  criterion.operation() = "subset";
  criterion.operation_id() = policy::Operator::subset;
  policy::FilterRule rule;
  rule._name() = "allow-first-hop";
  rule.condition() = "matchAll";
  rule.condition_id() = policy::RuleCondition::matchAll;
  rule.criteria() = {std::move(criterion)};
  rule.ruleMatchAction() = "allow";
  rule.ruleMatchAction_id() = policy::RuleAction::allow;
  rule.ruleMissAction() = "deny";
  rule.ruleMissAction_id() = policy::RuleAction::deny;
  policy::Filter filter;
  filter.ruleset() = {std::move(rule)};
  filter.rulesetMissAction() = "deny";
  filter.rulesetMissAction_id() = policy::RuleAction::deny;
  filters.objects()->emplace(area.importPolicy, std::move(filter));
}

policy::PolicyConfig
rbbFirstHopPolicy() {
  // Equivalent admission for these LIVE local origins. This fixture does not
  // run the RPL compiler, stop-tag rules, or downstream path-tag transforms.
  policy::OpenrTags tags;
  policy::Filters filters;
  addFirstHopFilter(tags, filters, kPlane, {kPlaneRg});
  addFirstHopFilter(tags, filters, kFadu, {kFaduRa, kFaduRb, kFaduRc});
  addFirstHopFilter(tags, filters, kXsw, {kXswRd, kXswRe, kXswRf});
  policy::PolicyConfig config;
  config.definitions()->openrTag() = std::move(tags);
  config.filters()->routePropagationPolicy() = std::move(filters);
  return config;
}

thrift::OriginatedPrefix
origin(
    const char* cidr,
    bool installToFib,
    const char* routeTag,
    std::initializer_list<HopTag> paths) {
  thrift::OriginatedPrefix prefix;
  prefix.prefix() = cidr;
  prefix.install_to_fib() = installToFib;
  std::set<std::string> tags{kLive, routeTag};
  for (const auto& path : paths) {
    tags.emplace(path.value);
  }
  prefix.tags() = std::move(tags);
  return prefix;
}

Topology
makeTopology(std::uint16_t& kvPort) {
  NodeOptions rb;
  rb.areas = {kPlane.area, kFadu.area, kXsw.area};
  rb.customizeConfig = [&kvPort](thrift::OpenrConfig& config) {
    kvPort = config.thrift_server()->kvstore_peer_port().value();
    config.area_policies() = rbbFirstHopPolicy();
    for (auto& area : *config.areas()) {
      for (const auto& peer : {kPlane, kFadu, kXsw}) {
        if (*area.area_id() == peer.area) {
          area.import_policy_name() = peer.importPolicy;
        }
      }
    }
    // Local GSC projection per rbb_openr_routes.cinc. The /24 is BGP only.
    config.originated_prefixes() = std::vector{
        origin(kLoop, /*installToFib=*/false, kLoopTag, {kPlaneRg}),
        origin(
            kLocator,
            /*installToFib=*/true,
            kLocatorTag,
            {kPlaneRg, kFaduRa, kFaduRc, kXswRd, kXswRf}),
        origin(
            kAggregate,
            /*installToFib=*/false,
            kAggregateTag,
            {kFaduRa, kFaduRb, kFaduRc, kXswRd, kXswRe, kXswRf}),
    };
  };
  TopologyBuilder topology{"rbb-route-scope"};
  topology.realNode(kRb, rb);
  for (const auto& peer : {kPlane, kFadu, kXsw}) {
    NodeOptions neighbor;
    neighbor.areas = {peer.area};
    LinkOptions link;
    link.area = peer.area;
    link.first.interfaceName = peer.rbInterface;
    link.second.interfaceName = std::string{"peer-"} + peer.rbInterface;
    topology.syntheticNode(peer.node, neighbor).link(kRb, peer.node, link);
  }
  return topology.build();
}

class KvStoreReader {
 public:
  explicit KvStoreReader(std::uint16_t port) : client_(connect(port)) {}

  std::optional<thrift::Value>
  read(const AreaPeer& peer, const char* cidr) {
    const auto key =
        PrefixKey(kRb, folly::IPAddress::createNetwork(cidr), peer.area)
            .getPrefixKeyV2();
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(publication, {key}, peer.area);
    const auto& values = *publication.keyVals();
    const auto it = values.find(key);
    return it == values.end() ? std::nullopt
                              : std::optional<thrift::Value>{it->second};
  }

 private:
  apache::thrift::RocketClientChannel::Ptr
  connect(std::uint16_t port) {
    auto socket = folly::AsyncSocket::newSocket(&eventBase_, "::1", port, 5000);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(5000);
    return channel;
  }

  folly::EventBase eventBase_;
  apache::thrift::Client<thrift::KvStoreService> client_;
};

void
expectExport(
    OpenrE2eLab& lab,
    KvStoreReader& wire,
    const AreaPeer& peer,
    const char* cidr,
    const char* tag) {
  SCOPED_TRACE(peer.area);
  ASSERT_TRUE(
      lab.awaitPeerPrefix(peer.node, cidr, /*isAdvertised=*/true, kTimeout))
      << cidr;
  const auto value = wire.read(peer, cidr);
  ASSERT_TRUE(value);
  ASSERT_TRUE(value->value().has_value());
  apache::thrift::CompactSerializer serializer;
  const auto database =
      readThriftObjStr<thrift::PrefixDatabase>(*value->value(), serializer);
  EXPECT_EQ(kRb, *database.thisNodeName());
  EXPECT_FALSE(*database.deletePrefix());
  ASSERT_EQ(1, database.prefixEntries()->size());
  const auto& entry = database.prefixEntries()->front();
  EXPECT_EQ(
      folly::IPAddress::createNetwork(cidr), toIPNetwork(*entry.prefix()));
  EXPECT_EQ(thrift::PrefixType::CONFIG, *entry.type());
  EXPECT_TRUE(entry.tags()->contains(kLive));
  EXPECT_TRUE(entry.tags()->contains(tag));
  EXPECT_TRUE(entry.area_stack()->empty());
}

void
expectNoExport(
    OpenrE2eLab& lab,
    KvStoreReader& wire,
    const AreaPeer& peer,
    const char* cidr) {
  SCOPED_TRACE(peer.area);
  EXPECT_FALSE(
      lab.awaitPeerPrefix(peer.node, cidr, /*isAdvertised=*/true, kObserve))
      << cidr;
  EXPECT_FALSE(wire.read(peer, cidr)) << cidr;
}

void
expectLocatorWrite(OpenrE2eLab& lab, bool accepted) {
  const auto deadline = Clock::now() + kTimeout;
  const auto locator = toIpPrefix(kLocator);
  while (Clock::now() < deadline) {
    const auto remaining =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
    const auto call = lab.awaitFibServiceCall(std::max(kSnapshot, remaining));
    if (!call) {
      break;
    }
    const auto& outcome =
        accepted ? call->acceptedPrefixes : call->failedAddPrefixes;
    if (std::find(outcome.begin(), outcome.end(), kLocator) == outcome.end()) {
      continue;
    }
    EXPECT_EQ(kFibClient, call->clientId);
    EXPECT_TRUE(
        call->method == "syncFib" || call->method == "addUnicastRoutes");
    const auto route = std::find_if(
        call->routes.begin(), call->routes.end(), [&](const auto& entry) {
          return *entry.dest() == locator;
        });
    ASSERT_NE(call->routes.end(), route);
    EXPECT_TRUE(route->nextHops()->empty());
    return;
  }
  FAIL() << "Missing locator discard route: accepted=" << accepted;
}

TEST(RbbRouteScopeE2ETest, LocalLiveRoutesReachOnlyTheirFirstHopAreas) {
  std::uint16_t kvPort{0};
  OpenrE2eLab lab{makeTopology(kvPort)};
  lab.setFibServiceRejectedPrefixes({kLocator});
  lab.startFibServiceObservation();
  lab.start();
  ASSERT_NE(0, kvPort);
  for (const auto& peer : {kPlane, kFadu, kXsw}) {
    ASSERT_TRUE(lab.awaitAdjacency(peer.node, /*isUp=*/true, kTimeout))
        << peer.area;
  }
  KvStoreReader wire{kvPort};
  ASSERT_NO_FATAL_FAILURE(expectLocatorWrite(lab, /*accepted=*/false));

  // Each area has a positive advertisement while the locator lacks FIB ACK.
  ASSERT_NO_FATAL_FAILURE(expectExport(lab, wire, kPlane, kLoop, kLoopTag));
  for (const auto& mesh : {kFadu, kXsw}) {
    ASSERT_NO_FATAL_FAILURE(
        expectExport(lab, wire, mesh, kAggregate, kAggregateTag));
  }
  for (const auto& peer : {kPlane, kFadu, kXsw}) {
    expectNoExport(lab, wire, peer, kLocator);
  }
  EXPECT_TRUE(lab.awaitRouteAbsent(kLocator, kSnapshot));

  lab.setFibServiceRejectedPrefixes({});
  ASSERT_NO_FATAL_FAILURE(expectLocatorWrite(lab, /*accepted=*/true));
  for (const auto& peer : {kPlane, kFadu, kXsw}) {
    ASSERT_NO_FATAL_FAILURE(
        expectExport(lab, wire, peer, kLocator, kLocatorTag));
  }
  expectNoExport(lab, wire, kFadu, kLoop);
  expectNoExport(lab, wire, kXsw, kLoop);
  expectNoExport(lab, wire, kPlane, kAggregate);
  EXPECT_TRUE(lab.awaitPeerPrefix(
      kPlane.node, kLoop, /*isAdvertised=*/true, kSnapshot));
  for (const auto& mesh : {kFadu, kXsw}) {
    EXPECT_TRUE(lab.awaitPeerPrefix(
        mesh.node, kAggregate, /*isAdvertised=*/true, kSnapshot));
  }
  EXPECT_TRUE(lab.awaitProgrammedRoute(kLocator, {}, kSnapshot));
  EXPECT_TRUE(lab.awaitRouteAbsent(kLoop, kSnapshot));
  EXPECT_TRUE(lab.awaitRouteAbsent(kAggregate, kSnapshot));
}

} // namespace
} // namespace openr::e2e
