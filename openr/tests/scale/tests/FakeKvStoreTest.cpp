/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <memory>

#include <gtest/gtest.h>

#include <fmt/format.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

#include <openr/tests/scale/FakeKvStoreHandler.h>
#include <openr/tests/scale/FakeKvStoreManager.h>
#include <openr/tests/scale/KvStoreDataBuilder.h>
#include <openr/tests/scale/VirtualRouter.h>
#include <openr/tests/scale/facebook/BbfTopologyGenerator.h>

namespace openr {

namespace {

VirtualRouter
makeAreaRouter(const std::string& name, int id, const std::string& area) {
  VirtualRouter r;
  r.nodeName = name;
  r.nodeId = id;
  r.nodeLabel = id;
  r.area = area;
  return r;
}

} // namespace

class FakeKvStoreTest : public ::testing::Test {
 protected:
  void
  SetUp() override {
    /*
     * Create a simple BBF topology for testing
     */
    topology_ = BbfTopologyGenerator::createBbfSimple(
        numSpines_,
        numLeafs_,
        numPodsPerLeaf_,
        numPrefixesPerRouter_,
        numPrefixesPerPod_);

    /*
     * Collect neighbor names (spines)
     */
    for (int i = 0; i < numSpines_; ++i) {
      neighborNames_.push_back(fmt::format("spine-{}", i));
    }
  }

  int numSpines_{4};
  int numLeafs_{8};
  int numPodsPerLeaf_{2};
  int numPrefixesPerRouter_{10};
  int numPrefixesPerPod_{5};

  Topology topology_;
  std::vector<std::string> neighborNames_;
};

/*
 * Test KvStoreDataBuilder basic functionality
 */
TEST_F(FakeKvStoreTest, DataBuilderBuildsForNeighbor) {
  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);

  /*
   * Should have at least the adj key for spine-0
   */
  EXPECT_GT(kvData.size(), 0);

  /*
   * Check that spine-0's adj key exists with correct originator
   */
  auto adjKey = fmt::format("adj:spine-0");
  auto it = kvData.find(adjKey);
  ASSERT_NE(it, kvData.end()) << "Missing adj key for spine-0";
  EXPECT_EQ(*it->second.originatorId(), "spine-0");
}

TEST_F(FakeKvStoreTest, DataBuilderBuildsForAllNeighbors) {
  auto allKvData =
      KvStoreDataBuilder::buildForAllNeighbors(neighborNames_, topology_);

  EXPECT_EQ(allKvData.size(), neighborNames_.size());

  /*
   * Each neighbor should have unique adj key with their own originatorId
   */
  for (const auto& name : neighborNames_) {
    auto it = allKvData.find(name);
    ASSERT_NE(it, allKvData.end()) << "Missing KV data for " << name;

    auto adjKey = fmt::format("adj:{}", name);
    auto adjIt = it->second.find(adjKey);
    ASSERT_NE(adjIt, it->second.end()) << "Missing adj key for " << name;
    EXPECT_EQ(*adjIt->second.originatorId(), name);
  }
}

/*
 * Test FakeKvStoreHandler sync operations
 */
TEST_F(FakeKvStoreTest, HandlerReturnsAllKeysOnEmptyHashes) {
  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  size_t originalKeyCount = kvData.size();

  auto handler =
      std::make_shared<FakeKvStoreHandler>("spine-0", std::move(kvData));
  auto client = apache::thrift::makeTestClient(handler);

  /*
   * Request with no key hashes should return all keys
   */
  thrift::KeyDumpParams filter;
  auto result =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

  /*
   * Should return all keys since we have no hashes
   */
  EXPECT_EQ(result.keyVals()->size(), originalKeyCount);
}

TEST_F(FakeKvStoreTest, HandlerReturnsDiffOnPartialHashes) {
  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  size_t originalKeyCount = kvData.size();

  auto handler =
      std::make_shared<FakeKvStoreHandler>("spine-0", std::move(kvData));
  auto client = apache::thrift::makeTestClient(handler);

  /*
   * Build hashes for half the keys (simulate DUT having some keys)
   */
  thrift::KeyDumpParams filter;
  filter.keyValHashes() = thrift::KeyVals();

  auto fullKvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  size_t hashCount = 0;
  for (const auto& [key, value] : fullKvData) {
    if (hashCount >= originalKeyCount / 2) {
      break;
    }
    (*filter.keyValHashes())[key] = value;
    ++hashCount;
  }

  auto result =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

  /*
   * Should return keys that weren't in our hashes
   */
  EXPECT_GT(result.keyVals()->size(), 0);
  EXPECT_LE(result.keyVals()->size(), originalKeyCount - hashCount);
}

TEST_F(FakeKvStoreTest, HandlerUpdatesKey) {
  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  auto handler =
      std::make_shared<FakeKvStoreHandler>("spine-0", std::move(kvData));
  auto client = apache::thrift::makeTestClient(handler);

  /*
   * Create a new key-value
   */
  thrift::Value newValue;
  newValue.version() = 99;
  newValue.originatorId() = "test-originator";
  newValue.value() = "test-value";

  handler->updateKey("test-key", newValue);

  /*
   * Verify the key is now in the store
   */
  thrift::KeyDumpParams filter;
  auto result =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

  auto it = result.keyVals()->find("test-key");
  ASSERT_NE(it, result.keyVals()->end());
  EXPECT_EQ(*it->second.version(), 99);
  EXPECT_EQ(*it->second.originatorId(), "test-originator");
}

TEST_F(FakeKvStoreTest, HandlerRemovesKey) {
  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);

  /*
   * Get one key to remove (use begin iterator)
   */
  ASSERT_GT(kvData.size(), 0);
  std::string keyToRemove = kvData.begin()->first;

  auto handler =
      std::make_shared<FakeKvStoreHandler>("spine-0", std::move(kvData));
  auto client = apache::thrift::makeTestClient(handler);
  handler->removeKey(keyToRemove);

  /*
   * Verify the key is gone
   */
  thrift::KeyDumpParams filter;
  auto result =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

  EXPECT_EQ(result.keyVals()->find(keyToRemove), result.keyVals()->end());
}

TEST_F(FakeKvStoreTest, NamedPeerKeyTtlPreservesPayloadAndSiblingStore) {
  auto shared = std::make_shared<const thrift::KeyVals>();
  auto peer = std::make_shared<FakeKvStoreHandler>("peer-a", shared, "A");
  FakeKvStoreHandler sibling("peer-b", shared, "A");
  auto client = apache::thrift::makeTestClient(peer);
  thrift::Value value;
  value.version() = 7;
  value.originatorId() = "peer-a";
  value.value() = "test-value";
  value.ttl() = 5'000;
  peer->seedKey("test-key", value);
  const auto seeded = peer->getKvStore().at("test-key");
  EXPECT_TRUE(seeded.hash().has_value());
  EXPECT_TRUE(sibling.getKvStore().empty());
  EXPECT_EQ(shared, sibling.getSharedStore());
  EXPECT_THROW(
      peer->refreshKeyTtl("test-key", 6'000, 0), std::invalid_argument);
  peer->refreshKeyTtl("test-key", 6'000, 1);
  auto result =
      client->semifuture_getKvStoreKeyValsArea({"test-key"}, "A").get();
  const auto& refreshed = result.keyVals()->at("test-key");
  EXPECT_EQ(7, refreshed.version().value());
  EXPECT_EQ(seeded.hash().value(), refreshed.hash().value());
  EXPECT_EQ("test-value", refreshed.value().value());
  EXPECT_EQ(6'000, refreshed.ttl().value());
  EXPECT_EQ(1, refreshed.ttlVersion().value());
  EXPECT_TRUE(client->semifuture_getKvStoreKeyValsArea({"test-key"}, "B")
                  .get()
                  .keyVals()
                  ->empty());
  peer->removeKey("test-key");
  peer->removeKey("test-key");
  EXPECT_TRUE(peer->getKvStore().empty());
}

TEST_F(FakeKvStoreTest, ControlledRepliesKeepOtherRequestsLive) {
  auto peer =
      std::make_shared<FakeKvStoreHandler>("peer-a", thrift::KeyVals{}, "A");
  auto client = apache::thrift::makeTestClient(peer);
  thrift::FakePeerKvStoreAction dump;
  dump.operation() = thrift::FakePeerKvStoreOperation::SYNC_DUMP;
  peer->armReply(dump, thrift::FakePeerKvStoreReply::HOLD);
  auto pendingDump = client->semifuture_getKvStoreKeyValsFilteredArea(
      thrift::KeyDumpParams{}, "A");
  auto wrong = client
                   ->semifuture_getKvStoreKeyValsFilteredArea(
                       thrift::KeyDumpParams{}, "B")
                   .get();
  EXPECT_TRUE(wrong.keyVals()->empty());
  EXPECT_FALSE(pendingDump.isReady());

  thrift::FakePeerKvStoreAction flood;
  flood.operation() = thrift::FakePeerKvStoreOperation::FLOOD_WRITE;
  flood.key() = "test-key";
  peer->armReply(flood, thrift::FakePeerKvStoreReply::FAIL);
  thrift::KeySetParams write;
  thrift::Value value;
  value.version() = 1;
  value.originatorId() = "dut";
  value.value() = "test-value";
  write.keyVals()->emplace("test-key", value);
  EXPECT_ANY_THROW(client->semifuture_setKvStoreKeyVals(write, "A").get());
  EXPECT_TRUE(peer->getKvStore().empty());
  peer->releaseReply(dump);
  EXPECT_EQ("A", std::move(pendingDump).get().area().value());

  peer->armReply(flood, thrift::FakePeerKvStoreReply::HOLD);
  auto pendingFlood = client->semifuture_setKvStoreKeyVals(write, "A");
  auto read = client->semifuture_getKvStoreKeyValsArea({"test-key"}, "A").get();
  EXPECT_EQ("test-value", read.keyVals()->at("test-key").value().value());
  EXPECT_FALSE(pendingFlood.isReady());
  const auto records = peer->getRequests();
  ASSERT_EQ(3, records.size());
  EXPECT_TRUE(records[0].held().value());
  EXPECT_TRUE(records[1].failed().value());
  EXPECT_TRUE(records[2].held().value());
  EXPECT_EQ(value, records[2].values()->at("test-key"));
  peer->cancelHeldReplies();
  EXPECT_ANY_THROW(std::move(pendingFlood).get());
}

/*
 * Test FakeKvStoreManager basic operations
 */
TEST_F(FakeKvStoreTest, ManagerAssignsUniquePorts) {
  auto base = 0;
  FakeKvStoreManager manager(base, 2);

  auto kvData1 = KvStoreDataBuilder::buildForNeighbor(topology_);
  auto kvData2 = KvStoreDataBuilder::buildForNeighbor(topology_);

  uint16_t port1 = manager.addNeighbor("spine-0", std::move(kvData1));
  uint16_t port2 = manager.addNeighbor("spine-1", std::move(kvData2));

  EXPECT_EQ(port1, base);
  EXPECT_EQ(port2, base + 1);
  EXPECT_NE(port1, port2);
}

TEST_F(FakeKvStoreTest, ManagerGetPortThrowsForUnknown) {
  FakeKvStoreManager manager(0, 2);

  EXPECT_THROW(manager.getPort("nonexistent"), std::runtime_error);
}

TEST_F(FakeKvStoreTest, ManagerStartsAndStops) {
  FakeKvStoreManager manager(0, 2);

  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  manager.addNeighbor("spine-0", std::move(kvData));

  EXPECT_FALSE(manager.isRunning());

  manager.start();
  EXPECT_TRUE(manager.isRunning());

  /*
   * Give server time to bind
   */
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  manager.stop();
  EXPECT_FALSE(manager.isRunning());
}

TEST_F(FakeKvStoreTest, ManagerPropagatesKeyToAllNeighbors) {
  FakeKvStoreManager manager(0, 2);

  for (const auto& name : neighborNames_) {
    auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
    manager.addNeighbor(name, std::move(kvData));
  }

  /*
   * Propagate a new key
   */
  thrift::Value newValue;
  newValue.version() = 42;
  newValue.originatorId() = "propagated";
  newValue.value() = "propagated-value";

  manager.propagateKeyUpdate("propagated-key", newValue);

  /*
   * Verify all handlers have the key
   */
  for (const auto& name : neighborNames_) {
    auto handler = manager.getHandler(name);
    ASSERT_NE(handler, nullptr);

    auto client = apache::thrift::makeTestClient(handler);
    thrift::KeyDumpParams filter;
    auto result =
        client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

    auto it = result.keyVals()->find("propagated-key");
    ASSERT_NE(it, result.keyVals()->end())
        << "Neighbor " << name << " missing propagated key";
    EXPECT_EQ(*it->second.version(), 42);
  }
}

TEST_F(FakeKvStoreTest, AreaUpdatesKeepStoresIsolatedAndShared) {
  FakeKvStoreManager manager(0, 2);
  const auto base = std::make_shared<const thrift::KeyVals>();
  manager.addNeighbor("pod-1", base, "pod");
  manager.addNeighbor("pod-2", base, "pod");
  manager.addNeighbor("plane-1", base, "plane");
  manager.addNeighbor("default-1", base);

  thrift::Value value;
  value.version() = 5;
  value.originatorId() = "pod-1";
  value.value() = "value";

  manager.propagateKeyUpdate("one", value, "pod");
  manager.propagateKeyUpdates({{"two", value}}, "pod");
  manager.simulateNodeRemoval("pod-1", 6, "pod");

  const auto pod = manager.getHandler("pod-1")->getSharedStore();
  ASSERT_NE(pod, nullptr);
  EXPECT_EQ(manager.getHandler("pod-2")->getSharedStore(), pod);
  EXPECT_EQ(manager.getHandler("plane-1")->getSharedStore(), base);
  EXPECT_EQ(manager.getHandler("default-1")->getSharedStore(), base);
  EXPECT_EQ(pod->size(), 3);
  EXPECT_EQ(pod->at("one"), value);
  EXPECT_EQ(pod->at("two"), value);
  EXPECT_EQ(*pod->at("adj:pod-1").version(), 6);
}

/*
 * Test topology change simulation
 */
TEST_F(FakeKvStoreTest, SimulateLinkFlap) {
  FakeKvStoreManager manager(0, 2);

  for (const auto& name : neighborNames_) {
    auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
    manager.addNeighbor(name, std::move(kvData));
  }

  /*
   * Simulate link flap on spine-0 (removes adjacency to dut)
   */
  manager.simulateLinkFlap("spine-0", "dut", topology_, false);

  /*
   * All handlers should have updated adj:spine-0 key
   */
  for (const auto& name : neighborNames_) {
    auto handler = manager.getHandler(name);
    ASSERT_NE(handler, nullptr);

    auto client = apache::thrift::makeTestClient(handler);
    thrift::KeyDumpParams filter;
    auto result =
        client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

    auto it = result.keyVals()->find("adj:spine-0");
    ASSERT_NE(it, result.keyVals()->end());

    /*
     * Version should have been bumped
     */
    EXPECT_GE(*it->second.version(), 2);
  }
}

TEST_F(FakeKvStoreTest, SimulateNodeRemoval) {
  FakeKvStoreManager manager(0, 2);

  for (const auto& name : neighborNames_) {
    auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
    manager.addNeighbor(name, std::move(kvData));
  }

  /*
   * Simulate removal of spine-1
   */
  manager.simulateNodeRemoval("spine-1");

  /*
   * All handlers should have updated (overloaded, empty) adj:spine-1 key
   */
  for (const auto& name : neighborNames_) {
    auto handler = manager.getHandler(name);
    ASSERT_NE(handler, nullptr);

    auto client = apache::thrift::makeTestClient(handler);
    thrift::KeyDumpParams filter;
    auto result =
        client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

    auto it = result.keyVals()->find("adj:spine-1");
    ASSERT_NE(it, result.keyVals()->end());
    EXPECT_GE(*it->second.version(), 2);
  }
}

/*
 * Test Thrift client connectivity (integration test)
 */
TEST_F(FakeKvStoreTest, ThriftClientCanConnect) {
  FakeKvStoreManager manager(0, 2);

  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  manager.addNeighbor("spine-0", std::move(kvData));

  /*
   * Use makeTestClient to test handler directly (no network bind needed)
   */
  auto handler = manager.getHandler("spine-0");
  ASSERT_NE(handler, nullptr);

  auto client = apache::thrift::makeTestClient(handler);
  thrift::KeyDumpParams filter;
  auto result =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "0").get();

  EXPECT_GT(result.keyVals()->size(), 0);
}

/*
 * A handler serves keys only for its own area. A sync for any other area gets
 * an empty publication, modeling a node with no KvStoreDb in that area.
 */
TEST_F(FakeKvStoreTest, HandlerServesOnlyItsArea) {
  auto kvData = KvStoreDataBuilder::buildForNeighbor(topology_);
  size_t keyCount = kvData.size();
  ASSERT_GT(keyCount, 0);

  auto handler =
      std::make_shared<FakeKvStoreHandler>("spine-0", std::move(kvData), "pod");
  EXPECT_EQ("pod", handler->getArea());

  auto client = apache::thrift::makeTestClient(handler);
  thrift::KeyDumpParams filter;

  /* Querying the handler's own area returns its keys. */
  auto inArea =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "pod").get();
  EXPECT_EQ(keyCount, inArea.keyVals()->size());
  EXPECT_EQ("pod", *inArea.area());

  /* Querying a different area returns nothing. */
  auto otherArea =
      client->semifuture_getKvStoreKeyValsFilteredArea(filter, "plane").get();
  EXPECT_EQ(0, otherArea.keyVals()->size());
  EXPECT_EQ("plane", *otherArea.area());
}

/*
 * The manager records each neighbor's area and defaults to the default area
 * when one is not supplied.
 */
TEST_F(FakeKvStoreTest, ManagerTracksNeighborArea) {
  FakeKvStoreManager manager(0, 2);

  manager.addNeighbor(
      "spine-0", KvStoreDataBuilder::buildForNeighbor(topology_), "pod");
  EXPECT_EQ("pod", manager.getNeighborArea("spine-0"));
  auto handler = manager.getHandler("spine-0");
  ASSERT_NE(handler, nullptr);
  EXPECT_EQ("pod", handler->getArea());

  /* Default area when unspecified is the default area "0". */
  manager.addNeighbor(
      "spine-1", KvStoreDataBuilder::buildForNeighbor(topology_));
  EXPECT_EQ("0", manager.getNeighborArea("spine-1"));

  EXPECT_THROW(manager.getNeighborArea("nonexistent"), std::runtime_error);
}

/*
 * updateTopology rebuilds per area: each neighbor is reset to the store for its
 * own area, so a pod neighbor never serves a plane neighbor's keys.
 */
TEST_F(FakeKvStoreTest, UpdateTopologyIsAreaScoped) {
  Topology topo;
  topo.routers.emplace("spine-0", makeAreaRouter("spine-0", 1, "pod"));
  topo.routers.emplace("spine-1", makeAreaRouter("spine-1", 2, "plane"));
  topo.routerNames = {"spine-0", "spine-1"};

  FakeKvStoreManager manager(0, 2);
  manager.addNeighbor("spine-0", thrift::KeyVals{}, "pod");
  manager.addNeighbor("spine-1", thrift::KeyVals{}, "plane");

  manager.updateTopology(topo, {"spine-0", "spine-1"});

  thrift::KeyDumpParams filter;

  /* The pod neighbor serves its own adj key, not the plane neighbor's. */
  auto podClient =
      apache::thrift::makeTestClient(manager.getHandler("spine-0"));
  auto podPub =
      podClient->semifuture_getKvStoreKeyValsFilteredArea(filter, "pod").get();
  EXPECT_NE(podPub.keyVals()->find("adj:spine-0"), podPub.keyVals()->end());
  EXPECT_EQ(podPub.keyVals()->find("adj:spine-1"), podPub.keyVals()->end());

  /* The plane neighbor serves only the plane adj key. */
  auto planeClient =
      apache::thrift::makeTestClient(manager.getHandler("spine-1"));
  auto planePub =
      planeClient->semifuture_getKvStoreKeyValsFilteredArea(filter, "plane")
          .get();
  EXPECT_NE(planePub.keyVals()->find("adj:spine-1"), planePub.keyVals()->end());
  EXPECT_EQ(planePub.keyVals()->find("adj:spine-0"), planePub.keyVals()->end());
}

} // namespace openr
