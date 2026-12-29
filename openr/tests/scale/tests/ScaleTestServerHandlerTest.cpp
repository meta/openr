/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/coro/Task.h>
#include <gtest/gtest.h>

#include <thrift/lib/cpp2/protocol/Serializer.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrCtrl.h>
#include <openr/tests/scale/ScaleTestServerHandler.h>
#include <openr/tests/scale/Session.h>
#include <openr/tests/scale/if/gen-cpp2/ScaleTestServer.h>
#include <openr/tests/scale/if/gen-cpp2/ScaleTestServer_types.h>
#include <openr/tests/scale/tests/SessionTestUtil.h>

namespace openr {

/*
 * Spin the handler behind a ScopedServerInterfaceThread so tests exercise
 * the real Thrift dispatch path (avoids facebook-thrift-handler-direct-call
 * lint by calling generated client methods instead of sync_* directly).
 */
class ScaleTestServerHandlerTest : public ::testing::Test {
 protected:
  void
  SetUp() override {
    auto handler = std::make_shared<ScaleTestServerHandler>();
    runner_ =
        std::make_unique<apache::thrift::ScopedServerInterfaceThread>(handler);
    client_ =
        runner_->newClient<apache::thrift::Client<thrift::ScaleTestServer>>();
  }

  std::unique_ptr<apache::thrift::ScopedServerInterfaceThread> runner_;
  std::unique_ptr<apache::thrift::Client<thrift::ScaleTestServer>> client_;
};

namespace {

class AreaRecordingDut final : public thrift::OpenrCtrlSvIf {
 public:
  using Writes = std::vector<std::pair<std::string, thrift::KeyVals>>;

  folly::coro::movable_task<std::unique_ptr<std::string>>
  co_getMyNodeName() override {
    co_return std::make_unique<std::string>("dut");
  }

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    std::lock_guard<std::mutex> lock(mutex_);
    writes_.emplace_back(std::move(*area), std::move(*params->keyVals()));
    if (std::exchange(failNext_, false)) {
      throw std::runtime_error("test write failure");
    }
    co_return;
  }

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsArea(
      std::unique_ptr<std::vector<std::string>> keys,
      std::unique_ptr<std::string> area) override {
    std::lock_guard<std::mutex> lock(mutex_);
    auto publication = std::make_unique<thrift::Publication>();
    publication->area() = *area;
    if (const auto it = prefixKeys_.find(*area); it != prefixKeys_.end()) {
      for (const auto& key : *keys) {
        if (const auto value = it->second.find(key);
            value != it->second.end()) {
          publication->keyVals()->emplace(key, value->second);
        }
      }
    }
    co_return publication;
  }

  folly::coro::movable_task<std::unique_ptr<thrift::SetKeyValsResult>>
  co_setKvStoreKeyValues(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    std::lock_guard<std::mutex> lock(mutex_);
    auto result = std::make_unique<thrift::SetKeyValsResult>();
    auto& keys = prefixKeys_[*area];
    const bool reject = std::exchange(failNext_, false);
    for (const auto& [key, value] : *params->keyVals()) {
      const auto old = keys.find(key);
      if (reject ||
          (old != keys.end() && *value.version() <= *old->second.version())) {
        result->noMergeReasons()->emplace(
            key, thrift::KvStoreNoMergeReason::OLD_VERSION);
      } else {
        keys.insert_or_assign(key, value);
      }
    }
    writes_.emplace_back(std::move(*area), std::move(*params->keyVals()));
    co_return result;
  }

  void
  seedPrefix(std::string area, std::string key, thrift::Value value) {
    std::lock_guard<std::mutex> lock(mutex_);
    prefixKeys_[std::move(area)].emplace(std::move(key), std::move(value));
  }

  Writes
  takeWrites() {
    std::lock_guard<std::mutex> lock(mutex_);
    return std::exchange(writes_, Writes{});
  }

  void
  failNextWrite() {
    std::lock_guard<std::mutex> lock(mutex_);
    failNext_ = true;
  }

 private:
  std::mutex mutex_;
  bool failNext_{false};
  std::map<std::string, thrift::KeyVals> prefixKeys_;
  Writes writes_;
};

void
expectWritesInAreas(
    const AreaRecordingDut::Writes& writes,
    const Session& session,
    const std::set<std::string>& expectedAreas) {
  std::set<std::string> actualAreas;
  for (const auto& [area, keyVals] : writes) {
    ASSERT_FALSE(keyVals.empty());
    actualAreas.insert(area);
    for (const auto& [key, value] : keyVals) {
      EXPECT_EQ(area, session.topology().getRouter(*value.originatorId()).area)
          << key;
    }
  }
  EXPECT_EQ(actualAreas, expectedAreas);
}

std::map<std::string, thrift::Adjacency>
readPeerAdjacencies(
    const AreaRecordingDut::Writes& writes,
    const std::string& node,
    const std::string& peer) {
  const auto key = "adj:" + node;
  for (auto it = writes.rbegin(); it != writes.rend(); ++it) {
    const auto found = it->second.find(key);
    if (found == it->second.end()) {
      continue;
    }
    thrift::AdjacencyDatabase database;
    apache::thrift::CompactSerializer::deserialize(
        *found->second.value(), database);
    std::map<std::string, thrift::Adjacency> result;
    for (const auto& adj : *database.adjacencies()) {
      if (*adj.otherNodeName() == peer) {
        result.emplace(*adj.ifName(), adj);
      }
    }
    return result;
  }
  throw std::runtime_error("No write for " + key);
}

} // namespace

TEST(ScaleTestSessionAreaTest, NodeAndLinkMutationsKeepTheirOriginatingAreas) {
  auto dut = std::make_shared<AreaRecordingDut>();
  apache::thrift::ScopedServerInterfaceThread dutServer(dut);
  auto cfg = test::MakeTestConfig();
  cfg.dut()->port() = dutServer.getPort();
  cfg.topology()->areas() = {"pod", "plane"};
  cfg.injection()->injectTopology() = true;
  cfg.injection()->numFakeKeysPerNode() = 1;
  Session session(cfg, 0);
  session.start();
  expectWritesInAreas(dut->takeWrites(), session, {"pod", "plane"});

  auto [a, b] = test::FindAdjacentPair(session);
  const auto& area = session.topology().getRouter(a).area;
  ASSERT_EQ(session.topology().getRouter(b).area, area);

  session.downNode(a);
  expectWritesInAreas(dut->takeWrites(), session, {area});
  session.upNode(a);
  expectWritesInAreas(dut->takeWrites(), session, {area});
  session.downLink(a, b);
  expectWritesInAreas(dut->takeWrites(), session, {area});
  session.upLink(a, b);
  expectWritesInAreas(dut->takeWrites(), session, {area});

  dut->failNextWrite();
  EXPECT_THROW(session.downLink(a, b), std::runtime_error);
  const auto rollback = dut->takeWrites();
  ASSERT_EQ(rollback.size(), 2);
  expectWritesInAreas(rollback, session, {area});
  for (const auto& [key, value] : rollback.front().second) {
    EXPECT_GT(*rollback.back().second.at(key).version(), *value.version());
  }
  EXPECT_TRUE(session.getStatus().downedLinks()->empty());

  std::vector<thrift::LinkRef> links;
  std::set<std::string> areas;
  for (const auto& [name, router] : session.topology().routers) {
    if (!router.adjacencies.empty() && areas.insert(router.area).second) {
      thrift::LinkRef link;
      link.localNode() = name;
      link.remoteNode() = router.adjacencies.front().remoteRouterName;
      links.push_back(std::move(link));
    }
  }
  ASSERT_EQ(links.size(), 2);
  session.downLinks(links);
  expectWritesInAreas(dut->takeWrites(), session, {"pod", "plane"});
  session.upLinks(links);
  expectWritesInAreas(dut->takeWrites(), session, {"pod", "plane"});

  const std::vector<std::string> nodes{
      *links.front().localNode(), *links.back().localNode()};
  session.downNodes(nodes);
  expectWritesInAreas(dut->takeWrites(), session, {"pod", "plane"});
  session.upNodes(nodes);
  expectWritesInAreas(dut->takeWrites(), session, {"pod", "plane"});
}

TEST_F(ScaleTestServerHandlerTest, SelectsOnlyOneParallelLink) {
  auto dut = std::make_shared<AreaRecordingDut>();
  apache::thrift::ScopedServerInterfaceThread dutServer(dut);
  auto cfg = test::MakeTestConfig();
  cfg.dut()->port() = dutServer.getPort();
  cfg.topology()->areas() = {"pod", "plane"};
  cfg.injection()->injectTopology() = true;

  const Session shape(cfg, /*basePortOverride=*/0);
  const auto [a, b] = test::FindAdjacentPair(shape);
  const auto& router = shape.topology().getRouter(a);
  const auto samePeer = [&](const auto& adjacency) {
    return adjacency.remoteRouterName == b;
  };
  const auto original = std::find_if(
      router.adjacencies.begin(), router.adjacencies.end(), samePeer);
  ASSERT_NE(original, router.adjacencies.end());
  const auto selected =
      std::find_if(original + 1, router.adjacencies.end(), samePeer);
  ASSERT_NE(selected, router.adjacencies.end());

  client_->sync_startTest(cfg);
  const auto initial = dut->takeWrites();
  const auto initialA = readPeerAdjacencies(initial, a, b);
  const auto initialB = readPeerAdjacencies(initial, b, a);
  ASSERT_EQ(initialA.size(), 2);
  ASSERT_EQ(initialB.size(), 2);

  thrift::LinkRef exact;
  exact.localNode() = a;
  exact.remoteNode() = b;
  exact.localIfName() = selected->localIfName;
  exact.remoteIfName() = selected->remoteIfName;
  auto wrong = exact;
  wrong.remoteIfName() = original->remoteIfName;
  EXPECT_THROW(
      client_->sync_setLinkState(wrong, false), thrift::UnknownAdjacencyError);
  auto ambiguous = exact;
  ambiguous.localIfName().reset();
  ambiguous.remoteIfName().reset();
  EXPECT_THROW(
      client_->sync_setLinkMetric(ambiguous, 50),
      thrift::UnknownAdjacencyError);
  EXPECT_TRUE(dut->takeWrites().empty());

  client_->sync_setLinkMetric(exact, 50);
  const auto metric = dut->takeWrites();
  ASSERT_EQ(metric.size(), 1);
  EXPECT_EQ(metric.front().first, router.area);
  EXPECT_EQ(metric.front().second.size(), 1);
  const auto updated = readPeerAdjacencies(metric, a, b);
  EXPECT_EQ(*updated.at(selected->localIfName).metric(), 50);
  EXPECT_EQ(
      *updated.at(selected->localIfName).rtt(),
      *initialA.at(selected->localIfName).rtt());
  EXPECT_EQ(
      updated.at(original->localIfName), initialA.at(original->localIfName));

  client_->sync_setLinkState(exact, false);
  const auto down = dut->takeWrites();
  const auto downA = readPeerAdjacencies(down, a, b);
  const auto downB = readPeerAdjacencies(down, b, a);
  ASSERT_EQ(downA.size(), 1);
  ASSERT_EQ(downB.size(), 1);
  EXPECT_EQ(
      downA.at(original->localIfName), initialA.at(original->localIfName));
  EXPECT_EQ(
      downB.at(original->remoteIfName), initialB.at(original->remoteIfName));

  thrift::LinkRef reversed;
  reversed.localNode() = b;
  reversed.remoteNode() = a;
  reversed.localIfName() = selected->remoteIfName;
  client_->sync_setLinkState(reversed, true);
  const auto up = dut->takeWrites();
  EXPECT_EQ(readPeerAdjacencies(up, a, b), updated);
  EXPECT_EQ(readPeerAdjacencies(up, b, a), initialB);

  dut->failNextWrite();
  EXPECT_ANY_THROW(client_->sync_setLinkState(exact, false));
  const auto rolledBack = dut->takeWrites();
  ASSERT_EQ(rolledBack.size(), 2);
  EXPECT_EQ(readPeerAdjacencies(rolledBack, a, b), updated);
  EXPECT_EQ(readPeerAdjacencies(rolledBack, b, a), initialB);

  client_->sync_downLink(a, b);
  const auto downPair = dut->takeWrites();
  EXPECT_TRUE(readPeerAdjacencies(downPair, a, b).empty());
  EXPECT_TRUE(readPeerAdjacencies(downPair, b, a).empty());
  client_->sync_upLink(a, b);
  const auto upPair = dut->takeWrites();
  EXPECT_EQ(readPeerAdjacencies(upPair, a, b), updated);
  EXPECT_EQ(readPeerAdjacencies(upPair, b, a), initialB);

  client_->sync_stopTest();
}

TEST_F(ScaleTestServerHandlerTest, ExactSyntheticPrefixLifecycle) {
  auto dut = std::make_shared<AreaRecordingDut>();
  apache::thrift::ScopedServerInterfaceThread dutServer(dut);
  auto cfg = test::MakeTestConfig();
  cfg.dut()->port() = dutServer.getPort();
  cfg.topology()->areas() = {"pod", "plane"};
  client_->sync_startTest(cfg);

  const std::string node = "pod-spine-0";
  const auto ipPrefix = toIpPrefix("2001:db8:10::/64");
  auto entry = createPrefixEntry(ipPrefix);
  const auto [key, retainedValue] =
      createPrefixKeyValue(node, 41, entry, "pod");
  dut->seedPrefix("pod", key, retainedValue);

  EXPECT_THROW(
      client_->sync_advertisePrefix("dut", "pod", entry),
      thrift::UnknownNodeError);
  EXPECT_THROW(
      client_->sync_advertisePrefix(node, "plane", entry),
      thrift::PrefixMutationError);
  auto invalid = entry;
  invalid.prefix()->prefixLength() = 256;
  EXPECT_THROW(
      client_->sync_advertisePrefix(node, "pod", invalid),
      thrift::PrefixMutationError);
  EXPECT_TRUE(dut->takeWrites().empty());

  const auto firstVersion = client_->sync_advertisePrefix(node, "pod", entry);
  EXPECT_EQ(firstVersion, 42);
  entry.tags()->insert("test:updated");
  dut->failNextWrite();
  EXPECT_THROW(
      client_->sync_advertisePrefix(node, "pod", entry),
      thrift::PrefixMutationError);
  const auto updateVersion = client_->sync_advertisePrefix(node, "pod", entry);
  EXPECT_EQ(updateVersion, firstVersion + 2);

  const auto withdrawalVersion =
      client_->sync_withdrawPrefix(node, "pod", ipPrefix);
  EXPECT_EQ(withdrawalVersion, updateVersion + 1);

  const auto writes = dut->takeWrites();
  ASSERT_EQ(writes.size(), 4);
  for (const auto& [area, keys] : writes) {
    EXPECT_EQ(area, "pod");
    ASSERT_EQ(keys.size(), 1);
    ASSERT_TRUE(keys.contains(key));
    EXPECT_EQ(*keys.at(key).originatorId(), node);
  }

  thrift::PrefixDatabase update;
  apache::thrift::CompactSerializer::deserialize(
      *writes[2].second.at(key).value(), update);
  EXPECT_FALSE(*update.deletePrefix());
  ASSERT_EQ(update.prefixEntries()->size(), 1);
  EXPECT_EQ(update.prefixEntries()->front(), entry);

  thrift::PrefixDatabase withdrawn;
  apache::thrift::CompactSerializer::deserialize(
      *writes.back().second.at(key).value(), withdrawn);
  EXPECT_TRUE(*withdrawn.deletePrefix());
  ASSERT_EQ(withdrawn.prefixEntries()->size(), 1);
  EXPECT_EQ(*withdrawn.prefixEntries()->front().prefix(), ipPrefix);
  EXPECT_EQ(*writes.back().second.at(key).version(), withdrawalVersion);

  client_->sync_stopTest();
}

TEST_F(ScaleTestServerHandlerTest, StopBeforeStartThrows) {
  EXPECT_THROW(client_->sync_stopTest(), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, ListNodesBeforeStartThrows) {
  std::vector<std::string> out;
  EXPECT_THROW(client_->sync_listNodes(out), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, GetStatusBeforeStartReportsNotRunning) {
  thrift::TestStatus s;
  client_->sync_getTestStatus(s);
  EXPECT_FALSE(*s.running());
  EXPECT_FALSE(s.elapsedSec().has_value());
  EXPECT_FALSE(s.neighborCount().has_value());
}

TEST_F(ScaleTestServerHandlerTest, PrefixMutationRequiresRunningSession) {
  const auto ipPrefix = toIpPrefix("198.51.100.0/24");
  EXPECT_THROW(
      client_->sync_advertisePrefix(
          "spine-0", "0", createPrefixEntry(ipPrefix)),
      thrift::NotRunningError);
  EXPECT_THROW(
      client_->sync_withdrawPrefix("spine-0", "0", ipPrefix),
      thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, DownNodeBeforeStartThrows) {
  EXPECT_THROW(client_->sync_downNode("any"), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, DownLinkBeforeStartThrows) {
  EXPECT_THROW(client_->sync_downLink("a", "b"), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, DownNodesBeforeStartThrows) {
  EXPECT_THROW(client_->sync_downNodes({"a", "b"}), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, UpNodesBeforeStartThrows) {
  EXPECT_THROW(client_->sync_upNodes({"a", "b"}), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, DownLinksBeforeStartThrows) {
  thrift::LinkRef l;
  l.localNode() = "a";
  l.remoteNode() = "b";
  EXPECT_THROW(client_->sync_downLinks({l}), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, UpLinksBeforeStartThrows) {
  thrift::LinkRef l;
  l.localNode() = "a";
  l.remoteNode() = "b";
  EXPECT_THROW(client_->sync_upLinks({l}), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, FlapLinkBeforeStartThrows) {
  EXPECT_THROW(client_->sync_flapLink("a", "b", 1, 0), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, FlapLinksBeforeStartThrows) {
  thrift::LinkRef l;
  l.localNode() = "a";
  l.remoteNode() = "b";
  EXPECT_THROW(client_->sync_flapLinks({l}, 1, 0), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, NeighborStatsBeforeStartThrows) {
  thrift::NeighborStats out;
  EXPECT_THROW(client_->sync_getNeighborStats(out), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, SparkPeerControlsRequireRunningSession) {
  thrift::SparkPeerControls controls;
  EXPECT_THROW(
      client_->sync_configureSparkPeer("peer", controls),
      thrift::NotRunningError);
  EXPECT_THROW(
      client_->sync_restartSparkPeer("peer", 5), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, VerifyRoutesBeforeStartThrows) {
  thrift::RouteCounts out;
  EXPECT_THROW(client_->sync_verifyRoutes(out), thrift::NotRunningError);
}

TEST_F(ScaleTestServerHandlerTest, GetDutCountersBeforeStartReturnsEmpty) {
  std::map<std::string, int64_t> out;
  client_->sync_getDutCounters(out, "");
  EXPECT_TRUE(out.empty());
}

TEST_F(ScaleTestServerHandlerTest, StartWithInvalidConfigStaysNotRunning) {
  /*
   * A config that fails Session's validateConfig (here: default-constructed, so
   * dut.host is unset) makes the Session ctor throw SetupError inside
   * startTest, BEFORE any session is published. No DUT is needed to exercise
   * this path. The handler must surface the error AND leave session_ null so
   * the operator can retry with a corrected config: getTestStatus reports
   * not-running and per-session ops still throw NotRunningError.
   */
  thrift::ScaleTestConfig invalid; // dut.host unset -> TOPOLOGY_INVALID
  EXPECT_THROW(client_->sync_startTest(invalid), thrift::SetupError);

  thrift::TestStatus s;
  client_->sync_getTestStatus(s);
  EXPECT_FALSE(*s.running());

  std::vector<std::string> nodes;
  EXPECT_THROW(client_->sync_listNodes(nodes), thrift::NotRunningError);

  /*
   * A second start attempt must NOT be rejected with AlreadyRunningError: the
   * failed attempt left no residue. It still throws SetupError (config is bad),
   * proving the fast-reject pre-check saw a null session.
   */
  EXPECT_THROW(client_->sync_startTest(invalid), thrift::SetupError);
}

namespace {

TEST_F(ScaleTestServerHandlerTest, FakePeerKeyOperationsRequireSession) {
  thrift::FakePeerKey key;
  key.peerName() = "peer-a";
  key.area() = "A";
  key.key() = "test-key";
  EXPECT_THROW(
      client_->sync_seedFakePeerKey(key, thrift::Value{}),
      thrift::NotRunningError);
  EXPECT_THROW(
      client_->sync_refreshFakePeerKey(key, thrift::FakePeerTtlRefresh{}),
      thrift::NotRunningError);
  EXPECT_THROW(client_->sync_expireFakePeerKey(key), thrift::NotRunningError);
}

/*
 * One subscriber against a port that refuses connections. It fails its
 * subscribe once and then waits for a reconnect request.
 */
thrift::StreamClientsConfig
makeRefusedStreamClientsConfig() {
  thrift::StreamSubscriberGroup group;
  group.reconnectDelayMs() = -1;
  thrift::StreamClientsConfig config;
  config.subscribers() = {group};
  config.dut()->host() = "::1";
  config.dut()->port() = 1;
  return config;
}

} // namespace

TEST_F(ScaleTestServerHandlerTest, StreamClientsRunWithoutSession) {
  client_->sync_startStreamClients(makeRefusedStreamClientsConfig());

  thrift::StreamClientsStats stats;
  client_->sync_getStreamClientsStats(stats);
  EXPECT_TRUE(*stats.running());
  EXPECT_EQ(1, stats.subscribers()->size());
}

TEST_F(ScaleTestServerHandlerTest, StartStreamClientsNeedsDutWithoutSession) {
  EXPECT_THROW(
      client_->sync_startStreamClients(thrift::StreamClientsConfig{}),
      thrift::StreamClientError);
}

TEST_F(ScaleTestServerHandlerTest, StartStreamClientsTwiceThrows) {
  client_->sync_startStreamClients(makeRefusedStreamClientsConfig());
  EXPECT_THROW(
      client_->sync_startStreamClients(makeRefusedStreamClientsConfig()),
      thrift::AlreadyRunningError);
}

TEST_F(ScaleTestServerHandlerTest, StartStreamClientsRejectsInvalidConfig) {
  auto config = makeRefusedStreamClientsConfig();
  config.subscribers()->at(0).count() = -1;
  EXPECT_THROW(
      client_->sync_startStreamClients(config), thrift::StreamClientError);

  thrift::StreamClientsStats stats;
  client_->sync_getStreamClientsStats(stats);
  EXPECT_FALSE(*stats.running());
}

TEST_F(ScaleTestServerHandlerTest, ChangeStreamSubscribersRejectsUnknownId) {
  client_->sync_startStreamClients(makeRefusedStreamClientsConfig());
  thrift::StreamSubscriberChange change;
  change.ids() = {1};
  EXPECT_THROW(
      client_->sync_changeStreamSubscribers(change), thrift::StreamClientError);
}

TEST_F(
    ScaleTestServerHandlerTest, ChangeStreamSubscribersWithoutClientsThrows) {
  EXPECT_THROW(
      client_->sync_changeStreamSubscribers(thrift::StreamSubscriberChange{}),
      thrift::StreamClientError);
}

TEST_F(ScaleTestServerHandlerTest, StreamExpectationRequiresRunningClients) {
  EXPECT_THROW(
      client_->sync_armStreamExpectation(thrift::StreamExpectation{}),
      thrift::StreamClientError);
  EXPECT_THROW(
      client_->sync_armStreamSequenceExpectation(
          thrift::StreamSequenceExpectation{}),
      thrift::StreamClientError);
  EXPECT_THROW(
      client_->sync_getStreamExpectationStatus(0, 1),
      thrift::StreamClientError);
}

TEST_F(
    ScaleTestServerHandlerTest, InitialSnapshotRequiresConfiguredSubscriber) {
  thrift::StreamInitialSnapshot snapshot;
  EXPECT_THROW(
      client_->sync_getInitialStreamSnapshot(snapshot, 0),
      thrift::StreamClientError);

  auto config = makeRefusedStreamClientsConfig();
  config.subscribers()->at(0).captureInitialSnapshot() = true;
  client_->sync_startStreamClients(config);
  EXPECT_THROW(
      client_->sync_getInitialStreamSnapshot(snapshot, 1),
      thrift::StreamClientError);
  client_->sync_getInitialStreamSnapshot(snapshot, 0);
  EXPECT_EQ(thrift::StreamInitialSnapshotStatus::PENDING, *snapshot.status());
}

TEST_F(ScaleTestServerHandlerTest, StopStreamClientsEndsClients) {
  client_->sync_startStreamClients(makeRefusedStreamClientsConfig());

  client_->sync_stopStreamClients();

  thrift::StreamClientsStats stats;
  client_->sync_getStreamClientsStats(stats);
  EXPECT_FALSE(*stats.running());
  EXPECT_THROW(client_->sync_stopStreamClients(), thrift::StreamClientError);
}

TEST_F(ScaleTestServerHandlerTest, OverflowRecoveryRequiresEnabledSubscriber) {
  thrift::StreamOverflowRecovery recovery;
  EXPECT_THROW(
      client_->sync_getStreamOverflowRecovery(recovery, 0),
      thrift::StreamClientError);
  auto config = makeRefusedStreamClientsConfig();
  config.subscribers()->at(0).retainConnectionOnOverflow() = true;
  client_->sync_startStreamClients(config);
  client_->sync_getStreamOverflowRecovery(recovery, 0);
  EXPECT_FALSE(recovery.status().has_value());
  EXPECT_THROW(
      client_->sync_getStreamOverflowRecovery(recovery, 1),
      thrift::StreamClientError);
}

/*
 * Without a session, getDutCounters reads the DUT of the stream clients. A
 * DUT that refuses connections gives an empty map.
 */
TEST_F(ScaleTestServerHandlerTest, GetDutCountersWithStreamClientsDutDown) {
  client_->sync_startStreamClients(makeRefusedStreamClientsConfig());
  std::map<std::string, int64_t> out;
  client_->sync_getDutCounters(out, "");
  EXPECT_TRUE(out.empty());
}

} // namespace openr
