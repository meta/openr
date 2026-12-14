/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include <gtest/gtest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Types.h>
#include <openr/common/Util.h>
#include <openr/config/Config.h>
#include <openr/decision/Decision.h>
#include <openr/decision/RouteUpdate.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/messaging/ReplicateQueue.h>
#include <openr/tests/utils/Utils.h>

namespace openr {
namespace {

using namespace std::chrono_literals;
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "peer";
constexpr char kArea[] = "0";
constexpr char kPrefix[] = "2001:db8:1::/64";

std::pair<std::string, thrift::Value>
adjacencyKey(
    const char* node,
    const char* peer,
    const char* localIf,
    const char* remoteIf,
    const char* nextHop) {
  const auto db = createAdjDb(
      node,
      {createThriftAdjacency(
          peer,
          localIf,
          nextHop,
          "0.0.0.0",
          /*metric=*/1,
          /*adjLabel=*/0,
          /*isOverloaded=*/false,
          /*rtt=*/0,
          /*timestamp=*/0,
          /*weight=*/1,
          remoteIf)},
      /*nodeLabel=*/0,
      /*overLoadBit=*/false,
      kArea);
  apache::thrift::CompactSerializer serializer;
  return {
      std::string{"adj:"} + node,
      createThriftValue(1, node, writeThriftObjStr(db, serializer))};
}

class DecisionInitialPublicationTest : public testing::Test {
 protected:
  void
  SetUp() override {
    auto config = getBasicOpenrConfig(kDut);
    config.enable_rib_policy() = false;
    config.decision_config()->unblock_initial_routes_ms() = 8000;
    decision_ = std::make_unique<Decision>(
        std::make_shared<Config>(std::move(config)),
        peers_.getReader(),
        publications_.getReader(),
        staticRoutes_.getReader(),
        routes_,
        requests_);
    thread_ = std::thread{[this] { decision_->run(); }};
    decision_->waitUntilRunning();
  }

  void
  TearDown() override {
    peers_.close();
    publications_.close();
    staticRoutes_.close();
    decision_->stop();
    thread_.join();
  }

  messaging::ReplicateQueue<PeerEvent> peers_;
  messaging::ReplicateQueue<KvStorePublication> publications_;
  messaging::ReplicateQueue<DecisionRouteUpdate> staticRoutes_;
  messaging::ReplicateQueue<DecisionRouteUpdate> routes_;
  messaging::ReplicateQueue<KeyValueRequest> requests_;
  std::unique_ptr<Decision> decision_;
  std::thread thread_;
};

TEST_F(
    DecisionInitialPublicationTest, FirstRouteUpdateUsesUnblockingAdjacency) {
  auto reader = routes_.getReader();
  thrift::PeersMap peers;
  peers.emplace(kPeer, thrift::PeerSpec{});
  peers_.push(PeerEvent{{kArea, AreaPeerEvent(peers, {})}});
  thrift::Publication initial;
  initial.area() = kArea;
  initial.keyVals()->insert(
      adjacencyKey(kPeer, kDut, "peer-if", "dut-if", "fe80::1"));
  initial.keyVals()->insert(createPrefixKeyValue(
      kPeer, 1, createPrefixEntry(toIpPrefix(kPrefix)), kArea));
  publications_.push(std::move(initial));
  publications_.push(thrift::InitializationEvent::ADJACENCY_DB_SYNCED);
  publications_.push(thrift::InitializationEvent::KVSTORE_SYNCED);

  thrift::Publication last;
  last.area() = kArea;
  last.keyVals()->insert(
      adjacencyKey(kDut, kPeer, "dut-if", "peer-if", "fe80::2"));
  const auto deadline = std::chrono::steady_clock::now() + 3s;
  publications_.push(std::move(last));

  auto update = reader.get();
  ASSERT_FALSE(update.hasError());
  EXPECT_LT(std::chrono::steady_clock::now(), deadline);
  const auto delta = update.value().toThrift();
  ASSERT_EQ(1, delta.unicastRoutesToUpdate()->size());
  EXPECT_TRUE(delta.unicastRoutesToDelete()->empty());
  const auto& route = delta.unicastRoutesToUpdate()->front();
  EXPECT_EQ(toIpPrefix(kPrefix), *route.dest());
  ASSERT_EQ(1, route.nextHops()->size());
  const auto& nextHop = *route.nextHops()->front().address();
  EXPECT_EQ("fe80::2", toString(nextHop));
  EXPECT_EQ("dut-if", nextHop.ifName().value_or(""));
}

} // namespace
} // namespace openr
