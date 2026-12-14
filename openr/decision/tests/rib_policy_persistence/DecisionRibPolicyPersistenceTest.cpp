/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <fstream>
#include <future>
#include <memory>
#include <optional>
#include <thread>
#include <vector>

#include <folly/ScopeGuard.h>
#include <folly/testing/TestUtil.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Flags.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/config/Config.h>
#include <openr/decision/Decision.h>
#include <openr/decision/RouteUpdate.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/messaging/ReplicateQueue.h>
#include <openr/tests/utils/Utils.h>

namespace openr {
namespace {

using namespace std::chrono_literals;
using apache::thrift::CompactSerializer;
using apache::thrift::SimpleJSONSerializer;
constexpr auto kTtl = 3s;
constexpr auto kReadTimeout = kTtl + 3s;
constexpr int kWeight = 3;

TEST(DecisionRibPolicyPersistenceTest, RestoredPolicyExpiresWithoutInput) {
  gflags::FlagSaver flagSaver;
  folly::test::TemporaryDirectory dir;
  FLAGS_rib_policy_file = (dir.path() / "policy").string();

  const auto prefix = toIpPrefix("2001:db8:12::/64");
  const auto network = toIPNetwork(prefix);
  thrift::RibRouteActionWeight weight;
  weight.neighbor_to_weight()->emplace("2", kWeight);
  thrift::RibPolicyStatement statement;
  statement.name() = "weight-route";
  statement.matcher()->prefixes() = std::vector{prefix};
  statement.action()->set_weight() = weight;
  thrift::RibPolicy policy;
  policy.statements()->push_back(statement);
  policy.ttl_secs() = kTtl.count();
  {
    std::ofstream file{FLAGS_rib_policy_file};
    file << getCurrentTime<std::chrono::seconds>().count() << '\n'
         << std::chrono::duration_cast<std::chrono::milliseconds>(kTtl).count()
         << '\n'
         << SimpleJSONSerializer::serialize<std::string>(policy);
    file.close();
    ASSERT_TRUE(file);
  }

  auto config = getBasicOpenrConfig("1");
  config.enable_rib_policy() = true;
  config.decision_config()->debounce_min_ms() = 10;
  config.decision_config()->debounce_max_ms() = 50;
  messaging::ReplicateQueue<PeerEvent> peers;
  messaging::ReplicateQueue<KvStorePublication> kvStore;
  messaging::ReplicateQueue<DecisionRouteUpdate> staticRoutes;
  messaging::ReplicateQueue<DecisionRouteUpdate> routeUpdates;
  messaging::ReplicateQueue<KeyValueRequest> requests;
  auto reader = routeUpdates.getReader();
  Decision decision{
      std::make_shared<Config>(config),
      peers.getReader(),
      kvStore.getReader(),
      staticRoutes.getReader(),
      routeUpdates,
      requests};
  std::thread thread{[&] { decision.run(); }};
  SCOPE_EXIT {
    peers.close();
    kvStore.close();
    staticRoutes.close();
    routeUpdates.close();
    decision.stop();
    thread.join();
  };
  decision.waitUntilRunning();

  thrift::PeersMap initialPeers;
  initialPeers.emplace("2", thrift::PeerSpec{});
  peers.push(PeerEvent{{kTestingAreaName, AreaPeerEvent(initialPeers, {})}});
  const auto adj12 =
      createAdjacency("2", "1/2", "2/1", "fe80::2", "192.0.2.2", 1, 0);
  const auto adj21 =
      createAdjacency("1", "2/1", "1/2", "fe80::1", "192.0.2.1", 1, 0);
  kvStore.push(createThriftPublication(
      {{"adj:1", createAdjValue(CompactSerializer{}, "1", 1, {adj12})},
       {"adj:2", createAdjValue(CompactSerializer{}, "2", 1, {adj21})},
       {"prefix:2",
        createThriftValue(
            1,
            "2",
            CompactSerializer::serialize<std::string>(
                createPrefixDb("2", {createPrefixEntry(prefix)})))}},
      {}));
  kvStore.push(thrift::InitializationEvent::KVSTORE_SYNCED);
  kvStore.push(thrift::InitializationEvent::ADJACENCY_DB_SYNCED);

  const auto readWeight = [&]() -> std::optional<int> {
    auto pending = std::async(std::launch::async, [&]() -> std::optional<int> {
      while (auto update = reader.get()) {
        const auto& routes = update->unicastRoutesToUpdate;
        const auto it = routes.find(network);
        if (it != routes.end()) {
          const auto& nextHops = it->second.nexthops;
          EXPECT_EQ(1, nextHops.size());
          return nextHops.size() == 1
              ? std::optional<int>{*nextHops.begin()->weight()}
              : std::nullopt;
        }
      }
      return std::nullopt;
    });
    if (pending.wait_for(kReadTimeout) != std::future_status::ready) {
      routeUpdates.close();
      return std::nullopt;
    }
    return pending.get();
  };
  ASSERT_EQ(kWeight, readWeight()) << "Restored policy must affect startup";
  EXPECT_EQ(0, readWeight()) << "Expiry must rebuild routes without new input";
}

} // namespace
} // namespace openr
