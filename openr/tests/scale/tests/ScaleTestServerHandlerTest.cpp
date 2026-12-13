/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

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

#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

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

  folly::coro::Task<std::unique_ptr<std::string>>
  co_getMyNodeName() override {
    co_return std::make_unique<std::string>("dut");
  }

  folly::coro::Task<void>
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
      client_->sync_getStreamExpectationStatus(0, 1),
      thrift::StreamClientError);
}

TEST_F(ScaleTestServerHandlerTest, StopStreamClientsEndsClients) {
  client_->sync_startStreamClients(makeRefusedStreamClientsConfig());

  client_->sync_stopStreamClients();

  thrift::StreamClientsStats stats;
  client_->sync_getStreamClientsStats(stats);
  EXPECT_FALSE(*stats.running());
  EXPECT_THROW(client_->sync_stopStreamClients(), thrift::StreamClientError);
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
