/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/scale/KvStoreStreamClients.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <functional>
#include <iterator>
#include <map>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <system_error>
#include <vector>

#include <fb303/BaseService.h>
#include <folly/CancellationToken.h>
#include <folly/IPAddress.h>
#include <folly/SocketAddress.h>
#include <folly/Synchronized.h>
#include <folly/synchronization/SaturatingSemaphore.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp/transport/TTransportException.h>
#include <thrift/lib/cpp2/TrustedServerException.h>
#include <thrift/lib/cpp2/protocol/CompactProtocol.h>
#include <thrift/lib/cpp2/server/Cpp2ConnContext.h>
#include <thrift/lib/cpp2/server/ThriftServer.h>
#include <thrift/lib/cpp2/util/ScopedServerInterfaceThread.h>

#include <openr/if/gen-cpp2/OpenrCtrlCpp.h>
#include <openr/kvstore/KvStoreUtil.h>

namespace openr {

namespace {

using thrift::StreamEndReason;
using thrift::StreamEventKind;
using thrift::StreamExpectationStatus;
using thrift::StreamInitialSnapshotStatus;
using thrift::StreamOverflowRecoveryStatus;
using thrift::StreamSubscriberKind;
using thrift::StreamSubscriberState;
using StatsPredicate = std::function<bool(const thrift::StreamClientsStats&)>;

constexpr std::chrono::seconds kWaitTimeout{10};

thrift::Publication
makePublication(const std::vector<std::string>& keys) {
  thrift::Publication pub;
  pub.area() = "0";
  for (const auto& key : keys) {
    thrift::Value value;
    value.version() = 1;
    value.originatorId() = "node1";
    value.value() = "value-" + key;
    pub.keyVals()->emplace(key, std::move(value));
  }
  return pub;
}

std::string
ipBytes(std::string_view text) {
  const folly::IPAddress address{text};
  return std::string(
      reinterpret_cast<const char*>(address.bytes()), address.byteCount());
}

thrift::UnicastRoute
fibRoute(
    std::string_view destination, const std::vector<std::string>& nextHops) {
  thrift::UnicastRoute route;
  route.dest()->prefixAddress()->addr() = ipBytes(destination);
  route.dest()->prefixLength() = 64;
  for (const auto& address : nextHops) {
    thrift::NextHopThrift hop;
    hop.address()->addr() = ipBytes(address);
    hop.address()->ifName() = "eth1";
    route.nextHops()->push_back(std::move(hop));
  }
  return route;
}

thrift::UnicastRouteDetail
detailRoute(thrift::UnicastRoute route) {
  thrift::PrefixEntry bestRoute;
  bestRoute.prefix() = *route.dest();
  bestRoute.tags() = {"test-best"};
  thrift::UnicastRouteDetail detail;
  detail.unicastRoute() = std::move(route);
  detail.bestRoute() = std::move(bestRoute);
  return detail;
}

// The Thrift Compact size estimate Open/R uses for its stream limits.
int64_t
compactSize(const thrift::Publication& pub) {
  apache::thrift::CompactProtocolWriter writer;
  return pub.serializedSizeZC(&writer);
}

/*
 * OpenrCtrlCpp server double. Serves a fixed snapshot, rejects the next
 * `rejects` subscriptions with LOADSHEDDING, and hands each stream to the
 * test as a publisher.
 */
class FakeOpenrCtrlHandler final : public thrift::OpenrCtrlCppSvIf,
                                   public facebook::fb303::BaseService {
 public:
  using Publisher = apache::thrift::ServerStreamPublisher<thrift::Publication>;

  explicit FakeOpenrCtrlHandler(thrift::Publication snapshot)
      : facebook::fb303::BaseService("fake-openr"),
        snapshot_(std::move(snapshot)) {}

  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      std::vector<thrift::Publication>,
      thrift::Publication>>
  co_subscribeAndGetAreaKvStores(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::set<std::string>> areas) override {
    const auto address = peerAddress();
    auto state = state_.wlock();
    state->subscribeFilters.push_back(*filter);
    state->subscribeAreas.push_back(*areas);
    if (state->rejects > 0) {
      --state->rejects;
      throw apache::thrift::TrustedServerException::appOverloadError(
          "too many subscribers");
    }
    auto [stream, publisher] =
        apache::thrift::ServerStream<thrift::Publication>::createPublisher(
            [this] { streamEnded_.post(); });
    state->publishers.emplace_back(std::move(publisher));
    state->publisherSenderIds.push_back(filter->senderId().value_or(""));
    state->publisherPeerAddresses.push_back(address);
    if (!state->initialPublications) {
      co_return {{snapshot_}, std::move(stream)};
    }
    const KvStoreFilters matcher(
        *filter->keys(),
        *filter->originatorIds(),
        filter->oper().value_or(thrift::FilterOperator::AND));
    std::vector<thrift::Publication> snapshot;
    for (const auto& pub : *state->initialPublications) {
      if (areas->empty() || areas->contains(*pub.area())) {
        snapshot.push_back(dumpAllWithFilters(
            *pub.area(),
            *pub.keyVals(),
            matcher,
            *filter->doNotPublishValue()));
      }
    }
    co_return {std::move(snapshot), std::move(stream)};
  }

  folly::coro::movable_task<std::unique_ptr<std::string>>
  co_getMyNodeName() override {
    state_.wlock()->nodeNameProbeAddresses.push_back(peerAddress());
    co_return std::make_unique<std::string>("fake-node");
  }

  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      thrift::RouteDatabase,
      thrift::RouteDatabaseDelta>>
  co_subscribeAndGetFib() override {
    auto state = state_.wlock();
    co_return {state->fibSnapshot, makeFibStream(state->fib)};
  }

  folly::coro::movable_task<apache::thrift::ResponseAndServerStream<
      thrift::RouteDatabaseDetail,
      thrift::RouteDatabaseDeltaDetail>>
  co_subscribeAndGetFibDetail() override {
    auto state = state_.wlock();
    co_return {state->detailSnapshot, makeFibStream(state->detail)};
  }

  void
  setFibSnapshots(
      thrift::RouteDatabase normal, thrift::RouteDatabaseDetail detail) {
    state_.withWLock([&](auto& state) {
      state.fibSnapshot = std::move(normal);
      state.detailSnapshot = std::move(detail);
    });
  }

  void
  publishFib(thrift::RouteDatabaseDelta delta) {
    state_.rlock()->fib.publisher->next(std::move(delta));
  }

  void
  publishFibDetail(thrift::RouteDatabaseDeltaDetail delta) {
    state_.rlock()->detail.publisher->next(std::move(delta));
  }

  void
  overflowFibDetail() {
    auto detail = state_.withWLock([](auto& state) {
      return std::exchange(state.detail.publisher, std::nullopt);
    });
    std::move(detail.value())
        .complete(
            folly::make_exception_wrapper<std::runtime_error>(
                "FIB stream queue limit exceeded"));
  }

  std::vector<std::string>
  detailPeerAddresses() const {
    return state_.rlock()->detail.addresses;
  }

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> /* area */) override {
    state_.wlock()->pollFilters.push_back(*filter);
    co_return std::make_unique<thrift::Publication>(snapshot_);
  }

  void
  getRegexCounters(
      std::map<std::string, int64_t>& out,
      std::unique_ptr<std::string> regex) override {
    state_.wlock()->counterRegexes.push_back(*regex);
    out = {{"subscribers.kvstore", 1}};
  }

  void
  setRejects(int rejects) {
    state_.wlock()->rejects = rejects;
  }

  void
  setInitialPublications(std::vector<thrift::Publication> pubs) {
    state_.wlock()->initialPublications = std::move(pubs);
  }

  void
  publish(size_t stream, thrift::Publication pub) {
    state_.withRLock(
        [&](const auto& state) { state.publishers.at(stream)->next(pub); });
  }

  void
  fail(size_t stream, const std::string& message) {
    if (auto publisher = take(stream)) {
      std::move(*publisher)
          .complete(folly::make_exception_wrapper<std::runtime_error>(message));
    }
  }

  void
  complete(size_t stream) {
    if (auto publisher = take(stream)) {
      std::move(*publisher).complete();
    }
  }

  // A publisher must complete before it is destroyed.
  void
  completeAll() {
    const auto numStreams = state_.rlock()->publishers.size();
    for (size_t i = 0; i < numStreams; ++i) {
      complete(i);
    }
    auto [normal, detail] = state_.withWLock([](auto& state) {
      return std::pair{
          std::exchange(state.fib.publisher, std::nullopt),
          std::exchange(state.detail.publisher, std::nullopt)};
    });
    if (normal) {
      std::move(*normal).complete();
    }
    if (detail) {
      std::move(*detail).complete();
    }
  }

  // True once a stream ended on the server, by completion or cancellation.
  bool
  waitStreamEnded() {
    return streamEnded_.try_wait_for(kWaitTimeout);
  }

  size_t
  streamIndex(const std::string& senderId) const {
    auto state = state_.rlock();
    for (size_t i = 0; i < state->publishers.size(); ++i) {
      if (state->publisherSenderIds.at(i) == senderId &&
          state->publishers.at(i)) {
        return i;
      }
    }
    throw std::out_of_range("No active publisher for sender id: " + senderId);
  }

  std::vector<std::string>
  subscribePeerAddresses(const std::string& senderId) const {
    auto state = state_.rlock();
    std::vector<std::string> addresses;
    for (size_t i = 0; i < state->publisherSenderIds.size(); ++i) {
      if (state->publisherSenderIds.at(i) == senderId) {
        addresses.push_back(state->publisherPeerAddresses.at(i));
      }
    }
    return addresses;
  }

  std::vector<std::string>
  nodeNameProbeAddresses() const {
    return state_.rlock()->nodeNameProbeAddresses;
  }

  std::vector<thrift::KeyDumpParams>
  subscribeFilters() const {
    return state_.rlock()->subscribeFilters;
  }

  std::vector<std::set<std::string>>
  subscribeAreas() const {
    return state_.rlock()->subscribeAreas;
  }

  std::vector<thrift::KeyDumpParams>
  pollFilters() const {
    return state_.rlock()->pollFilters;
  }

  std::vector<std::string>
  counterRegexes() const {
    return state_.rlock()->counterRegexes;
  }

 private:
  template <typename Delta>
  struct FibPublisher {
    std::optional<apache::thrift::ServerStreamPublisher<Delta>> publisher;
    std::vector<std::string> addresses;
  };

  template <typename Delta>
  apache::thrift::ServerStream<Delta>
  makeFibStream(FibPublisher<Delta>& slot) {
    auto [stream, publisher] =
        apache::thrift::ServerStream<Delta>::createPublisher(
            [this] { streamEnded_.post(); });
    slot.publisher = std::move(publisher);
    slot.addresses.push_back(peerAddress());
    return std::move(stream);
  }

  struct State {
    int rejects{0};
    std::optional<std::vector<thrift::Publication>> initialPublications;
    std::vector<std::optional<Publisher>> publishers;
    std::vector<std::string> publisherSenderIds;
    std::vector<std::string> publisherPeerAddresses;
    std::vector<std::string> nodeNameProbeAddresses;
    std::vector<thrift::KeyDumpParams> subscribeFilters;
    std::vector<std::set<std::string>> subscribeAreas;
    std::vector<thrift::KeyDumpParams> pollFilters;
    std::vector<std::string> counterRegexes;
    thrift::RouteDatabase fibSnapshot;
    thrift::RouteDatabaseDetail detailSnapshot;
    FibPublisher<thrift::RouteDatabaseDelta> fib;
    FibPublisher<thrift::RouteDatabaseDeltaDetail> detail;
  };

  std::string
  peerAddress() {
    const auto* request = getRequestContext();
    const auto* connection =
        request ? request->getConnectionContext() : nullptr;
    const auto* peer = connection ? connection->getPeerAddress() : nullptr;
    return peer ? peer->describe() : "";
  }

  std::optional<Publisher>
  take(size_t stream) {
    auto state = state_.wlock();
    return std::exchange(state->publishers.at(stream), std::nullopt);
  }

  const thrift::Publication snapshot_;
  folly::Synchronized<State> state_;
  folly::SaturatingSemaphore<true> streamEnded_;
};

thrift::StreamSubscriberGroup
makeSubscriberGroup(int32_t count = 1) {
  thrift::StreamSubscriberGroup group;
  group.count() = count;
  group.areas() = {"0"};
  group.reconnectDelayMs() = 0;
  return group;
}

thrift::StreamClientsConfig
makeConfig(const thrift::StreamSubscriberGroup& group) {
  thrift::StreamClientsConfig config;
  config.subscribers() = {group};
  return config;
}

thrift::StreamSubscriberChange
makeChange(std::vector<int32_t> ids) {
  thrift::StreamSubscriberChange change;
  change.ids() = std::move(ids);
  return change;
}

} // namespace

class KvStoreStreamClientsTest : public ::testing::Test {
 protected:
  void
  TearDown() override {
    clients_.reset();
    if (fake_) {
      fake_->completeAll();
    }
    server_.reset();
  }

  /*
   * Starts the fake DUT on `port` (0: any free port). streamExpireTime sets
   * its Thrift credit timeout.
   */
  void
  startServer(
      uint16_t port = 0,
      std::optional<std::chrono::milliseconds> streamExpireTime =
          std::nullopt) {
    fake_ = std::make_shared<FakeOpenrCtrlHandler>(snapshot_);
    server_ = std::make_unique<apache::thrift::ScopedServerInterfaceThread>(
        fake_, "::1", port, [=](apache::thrift::ThriftServer& server) {
          if (streamExpireTime) {
            server.setStreamExpireTime(*streamExpireTime);
          }
        });
  }

  void
  stopServer() {
    fake_->completeAll();
    server_.reset();
  }

  // Starts the clients against the fake DUT unless `config` names a DUT.
  void
  startClients(thrift::StreamClientsConfig config) {
    if (!config.dut()->host().has_value()) {
      config.dut()->host() = "::1";
      config.dut()->port() = server_->getPort();
    }
    clients_ = std::make_unique<KvStoreStreamClients>(config, [this] {
      std::lock_guard lock(mutex_);
      statsChanged_.notify_all();
    });
  }

  void
  start(
      const thrift::StreamClientsConfig& config,
      std::optional<std::chrono::milliseconds> streamExpireTime =
          std::nullopt) {
    startServer(/*port=*/0, streamExpireTime);
    startClients(config);
  }

  // Waits until `predicate` holds for the client stats; false at timeout.
  bool
  waitForStats(const StatsPredicate& predicate) {
    std::unique_lock lock(mutex_);
    return statsChanged_.wait_for(
        lock, kWaitTimeout, [&] { return predicate(clients_->getStats()); });
  }

  bool
  waitForSubscriber(
      int32_t id,
      const std::function<bool(const thrift::StreamSubscriberStats&)>&
          predicate) {
    return waitForStats([&](const auto& stats) {
      return predicate(stats.subscribers()->at(id));
    });
  }

  bool
  waitForSubscriptions(int32_t id, int32_t subscriptions) {
    return waitForSubscriber(id, [&](const auto& sub) {
      return *sub.subscriptions() == subscriptions;
    });
  }

  thrift::StreamSubscriberStats
  subscriber(int32_t id) const {
    return clients_->getStats().subscribers()->at(id);
  }

  thrift::StreamExpectation
  expectation(StreamEventKind kind = StreamEventKind::UPDATE) const {
    thrift::StreamExpectation spec;
    spec.subscriberId() = 0;
    spec.area() = "0";
    spec.key() = "adj:node1";
    spec.kind() = kind;
    spec.timeoutMs() = 10000;
    return spec;
  }

  bool
  waitForStreaming(int32_t id = 0) {
    return waitForSubscriber(id, [](const auto& sub) {
      return *sub.state() == StreamSubscriberState::STREAMING;
    });
  }

  const thrift::Publication snapshot_{
      makePublication({"adj:node1", "prefix:node1"})};
  std::shared_ptr<FakeOpenrCtrlHandler> fake_;
  std::unique_ptr<apache::thrift::ScopedServerInterfaceThread> server_;
  std::unique_ptr<KvStoreStreamClients> clients_;
  std::mutex mutex_;
  std::condition_variable statsChanged_;
};

/*
 * A subscriber records the snapshot of its subscription, then each stream
 * message, in Compact size estimate bytes and keys.
 */
TEST_F(KvStoreStreamClientsTest, CountsSnapshotAndMessages) {
  start(makeConfig(makeSubscriberGroup()));
  ASSERT_TRUE(waitForSubscriptions(0, 1));

  const std::vector<thrift::Publication> updates{
      makePublication({"adj:a"}), makePublication({"adj:b", "adj:c"})};
  for (const auto& update : updates) {
    fake_->publish(0, update);
  }
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 2; }));

  const auto stats = subscriber(0);
  EXPECT_EQ(compactSize(snapshot_), *stats.snapshotBytes());
  EXPECT_EQ(2, *stats.snapshotKeys());
  EXPECT_EQ(
      compactSize(updates.at(0)) + compactSize(updates.at(1)),
      *stats.bytesReceived());
  EXPECT_EQ(3, *stats.keysReceived());
  EXPECT_EQ(StreamSubscriberState::STREAMING, *stats.state());
  EXPECT_THROW(clients_->getInitialSnapshot(0), std::invalid_argument);
}

TEST_F(KvStoreStreamClientsTest, CapturesFilteredInitialSnapshots) {
  startServer();
  auto first =
      makePublication({"test:alpha", "test:beta", "other:alpha", "other:beta"});
  first.keyVals()->at("test:beta").originatorId() = "node2";
  first.keyVals()->at("other:beta").originatorId() = "node2";
  first.keyVals()->at("test:alpha").ttlVersion() = 4;
  auto second = makePublication({"test:other-area"});
  second.area() = "1";
  fake_->setInitialPublications({first, second});

  auto allMatches = makeSubscriberGroup();
  allMatches.areas() = {"0", "1"};
  allMatches.captureInitialSnapshot() = true;
  allMatches.keyPrefixes() = {"^test:"};
  allMatches.originatorIds() = {"node1"};
  allMatches.filterOperator() = thrift::FilterOperator::AND;
  auto anyMatch = allMatches;
  anyMatch.areas() = {"0"};
  anyMatch.filterOperator() = thrift::FilterOperator::OR;
  anyMatch.doNotPublishValue() = true;
  auto config = makeConfig(allMatches);
  config.subscribers()->push_back(anyMatch);
  auto originatorOnly = makeSubscriberGroup();
  originatorOnly.originatorIds() = {"node1"};
  config.subscribers()->push_back(originatorOnly);
  for (auto& group : *config.subscribers()) {
    group.senderId() = "scale-{id}";
  }
  startClients(config);
  ASSERT_TRUE(waitForSubscriptions(0, 1));
  ASSERT_TRUE(waitForSubscriptions(1, 1));

  auto expectedAnd = first;
  expectedAnd.keyVals()->erase("test:beta");
  expectedAnd.keyVals()->erase("other:alpha");
  expectedAnd.keyVals()->erase("other:beta");
  const auto andSnapshot = clients_->getInitialSnapshot(0);
  EXPECT_EQ(StreamInitialSnapshotStatus::CAPTURED, *andSnapshot.status());
  EXPECT_EQ(
      (std::vector<thrift::Publication>{expectedAnd, second}),
      *andSnapshot.publications());

  auto expectedOr = first;
  expectedOr.keyVals()->erase("other:beta");
  for (auto& [key, value] : *expectedOr.keyVals()) {
    value.value().reset();
  }
  const auto orSnapshot = clients_->getInitialSnapshot(1);
  EXPECT_EQ(StreamInitialSnapshotStatus::CAPTURED, *orSnapshot.status());
  EXPECT_EQ(
      std::vector<thrift::Publication>{expectedOr}, *orSnapshot.publications());

  ASSERT_TRUE(waitForStreaming(2));
  auto spec = expectation();
  spec.subscriberId() = 2;
  spec.absent() = true;
  EXPECT_THROW(clients_->armExpectation(spec), std::invalid_argument);
  ASSERT_TRUE(waitForStreaming(1));
  spec.subscriberId() = 1;
  spec.absent() = false;
  EXPECT_THROW(clients_->armExpectation(spec), std::invalid_argument);
  spec.key() = "test:alpha";
  spec.hasValue() = false;
  spec.ttlVersion() = 4;
  const auto metadata = clients_->armExpectation(spec);
  fake_->publish(fake_->streamIndex("scale-1"), expectedOr);
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  EXPECT_EQ(
      StreamExpectationStatus::SATISFIED,
      clients_->getExpectationStatus(1, metadata));
}

TEST_F(KvStoreStreamClientsTest, RetainsFirstSuccessfulSnapshot) {
  startServer();
  fake_->setRejects(1);
  auto group = makeSubscriberGroup();
  group.captureInitialSnapshot() = true;
  group.reconnectDelayMs() = -1;
  startClients(makeConfig(group));
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.lastEndReason() == StreamEndReason::LOADSHEDDING;
  }));
  EXPECT_EQ(
      StreamInitialSnapshotStatus::PENDING,
      *clients_->getInitialSnapshot(0).status());

  auto reconnect = makeChange({0});
  reconnect.reconnect() = true;
  clients_->change(reconnect);
  ASSERT_TRUE(waitForSubscriptions(0, 1));
  const auto captured = clients_->getInitialSnapshot(0);
  EXPECT_EQ(StreamInitialSnapshotStatus::CAPTURED, *captured.status());
  EXPECT_EQ(
      std::vector<thrift::Publication>{snapshot_}, *captured.publications());

  fake_->setInitialPublications({makePublication({"adj:new"})});
  clients_->change(reconnect);
  ASSERT_TRUE(waitForSubscriptions(0, 2));
  EXPECT_EQ(captured, clients_->getInitialSnapshot(0));
}

TEST_F(KvStoreStreamClientsTest, SnapshotLimitDoesNotInterruptSubscriber) {
  startServer();
  auto oversized = makePublication({"adj:large"});
  oversized.keyVals()->at("adj:large").value() = std::string(1 << 20, 'x');
  fake_->setInitialPublications({std::move(oversized)});
  auto group = makeSubscriberGroup();
  group.captureInitialSnapshot() = true;
  startClients(makeConfig(group));
  ASSERT_TRUE(waitForStreaming());
  const auto captured = clients_->getInitialSnapshot(0);
  EXPECT_EQ(StreamInitialSnapshotStatus::LIMIT_EXCEEDED, *captured.status());
  EXPECT_TRUE(captured.publications()->empty());

  fake_->publish(0, makePublication({"adj:live"}));
  EXPECT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
}

TEST_F(KvStoreStreamClientsTest, RejectsTooManySnapshotSubscribers) {
  startServer();
  auto group = makeSubscriberGroup(17);
  group.captureInitialSnapshot() = true;
  EXPECT_THROW(startClients(makeConfig(group)), std::invalid_argument);
}

/*
 * Each subscriber sends the group filter and areas, with "{id}" in the
 * senderId replaced by its id.
 */
TEST_F(KvStoreStreamClientsTest, MatchesOnlyAnExactFutureUpdate) {
  auto group = makeSubscriberGroup(2);
  group.senderId() = "scale-{id}";
  start(makeConfig(group));
  ASSERT_TRUE(waitForStreaming(0));
  ASSERT_TRUE(waitForStreaming(1));
  const auto filters = fake_->subscribeFilters();
  ASSERT_EQ(2, filters.size());
  const size_t observer =
      filters.at(0).senderId().value_or("") == "scale-0" ? 0 : 1;
  const size_t other = 1 - observer;
  fake_->publish(observer, makePublication({"adj:node1"}));
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 1; }));

  auto spec = expectation();
  spec.version() = 1;
  spec.originatorId() = "node1";
  spec.value() = "value-adj:node1";
  const auto id = clients_->armExpectation(spec);
  EXPECT_EQ(
      StreamExpectationStatus::PENDING, clients_->getExpectationStatus(0, id));
  EXPECT_THROW(clients_->armExpectation(spec), std::invalid_argument);
  EXPECT_THROW(clients_->getExpectationStatus(1, id), std::invalid_argument);

  const auto exact = makePublication({"adj:node1"});
  auto wrongArea = exact;
  wrongArea.area() = "1";
  auto wrongVersion = exact;
  wrongVersion.keyVals()->at("adj:node1").version() = 2;
  auto wrongOriginator = exact;
  wrongOriginator.keyVals()->at("adj:node1").originatorId() = "node2";
  auto wrongValue = exact;
  wrongValue.keyVals()->at("adj:node1").value() = "different";
  auto ttlOnly = exact;
  ttlOnly.keyVals()->at("adj:node1").value().reset();
  fake_->publish(other, exact);
  fake_->publish(observer, std::move(wrongArea));
  fake_->publish(observer, std::move(wrongVersion));
  fake_->publish(observer, std::move(wrongOriginator));
  fake_->publish(observer, std::move(wrongValue));
  fake_->publish(observer, std::move(ttlOnly));
  fake_->publish(observer, makePublication({"adj:node10"}));
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 7; }));
  EXPECT_EQ(
      StreamExpectationStatus::PENDING, clients_->getExpectationStatus(0, id));

  fake_->publish(observer, exact);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 8; }));
  EXPECT_EQ(
      StreamExpectationStatus::SATISFIED,
      clients_->getExpectationStatus(0, id));
}

TEST_F(KvStoreStreamClientsTest, ExpiryMakesAbsenceAssertionFail) {
  start(makeConfig(makeSubscriberGroup()));
  ASSERT_TRUE(waitForStreaming());

  auto spec = expectation(StreamEventKind::EXPIRY);
  spec.absent() = true;
  const auto id = clients_->armExpectation(spec);
  fake_->publish(0, makePublication({"adj:node1"}));
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  EXPECT_EQ(
      StreamExpectationStatus::PENDING, clients_->getExpectationStatus(0, id));

  auto expiry = makePublication({});
  expiry.expiredKeys() = {"adj:node1"};
  fake_->publish(0, std::move(expiry));
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 2; }));
  EXPECT_EQ(
      StreamExpectationStatus::UNEXPECTED_EVENT,
      clients_->getExpectationStatus(0, id));
}

TEST_F(KvStoreStreamClientsTest, MatchesValuePresenceAndTtlVersion) {
  auto group = makeSubscriberGroup();
  group.ignoreTtl() = false;
  start(makeConfig(group));
  ASSERT_TRUE(waitForStreaming());

  auto spec = expectation();
  spec.hasValue() = false;
  spec.ttlVersion() = 2;
  const auto id = clients_->armExpectation(spec);

  auto pub = makePublication({"adj:node1"});
  auto& value = pub.keyVals()->at("adj:node1");
  value.ttlVersion() = 2;
  fake_->publish(0, pub);
  value.value().reset();
  value.ttlVersion() = 1;
  fake_->publish(0, pub);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 2; }));
  EXPECT_EQ(
      StreamExpectationStatus::PENDING, clients_->getExpectationStatus(0, id));

  value.ttlVersion() = 2;
  fake_->publish(0, pub);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 3; }));
  EXPECT_EQ(
      StreamExpectationStatus::SATISFIED,
      clients_->getExpectationStatus(0, id));
}

TEST_F(KvStoreStreamClientsTest, ChecksConsecutiveBatchesAfterResume) {
  auto group = makeSubscriberGroup();
  group.ignoreTtl() = false;
  group.bufferSize() = 0;
  group.stalled() = true;
  start(makeConfig(group));
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STALLED;
  }));

  thrift::StreamPublicationExpectation batch;
  batch.area() = "0";
  thrift::StreamValueExpectation refresh;
  refresh.hasValue() = false;
  refresh.ttlVersion() = 2;
  batch.keyVals() = {{"adj:node1", refresh}, {"prefix:node1", {}}};
  thrift::StreamPublicationExpectation expiry;
  expiry.area() = "0";
  expiry.expiredKeys() = {"prefix:node1"};
  thrift::StreamSequenceExpectation spec;
  spec.subscriberId() = 0;
  spec.publications() = {batch, expiry};
  spec.timeoutMs() = 10000;

  const auto id = clients_->armSequenceExpectation(spec);
  EXPECT_THROW(clients_->armExpectation(expectation()), std::invalid_argument);
  auto pub = makePublication({"adj:node1", "prefix:node1"});
  pub.keyVals()->at("adj:node1").value().reset();
  pub.keyVals()->at("adj:node1").ttlVersion() = 2;
  auto expired = makePublication({});
  expired.expiredKeys() = {"prefix:node1"};
  fake_->publish(0, pub);
  fake_->publish(0, expired);
  auto resume = makeChange({0});
  resume.stalled() = false;
  clients_->change(resume);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 2; }));
  EXPECT_EQ(
      StreamExpectationStatus::SATISFIED,
      clients_->getExpectationStatus(0, id));

  const auto wrongOrder = clients_->armSequenceExpectation(spec);
  fake_->publish(0, expired);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 3; }));
  EXPECT_EQ(
      StreamExpectationStatus::UNEXPECTED_EVENT,
      clients_->getExpectationStatus(0, wrongOrder));

  const auto extraKey = clients_->armSequenceExpectation(spec);
  auto extra = makePublication({"adj:unexpected"});
  pub.keyVals()->merge(*extra.keyVals());
  fake_->publish(0, pub);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 4; }));
  EXPECT_EQ(
      StreamExpectationStatus::UNEXPECTED_EVENT,
      clients_->getExpectationStatus(0, extraKey));
}

TEST_F(KvStoreStreamClientsTest, ReturnsDistinctVerdictsAtDeadline) {
  start(makeConfig(makeSubscriberGroup()));
  ASSERT_TRUE(waitForStreaming());
  auto spec = expectation();
  spec.timeoutMs() = 1;
  folly::SaturatingSemaphore<true> deadline;
  for (const auto absent : {false, true}) {
    spec.absent() = absent;
    const auto id = clients_->armExpectation(spec);
    // An unsignalled timed wait gives the observation clock time to expire.
    ASSERT_FALSE(deadline.try_wait_for(std::chrono::milliseconds(50)));
    EXPECT_EQ(
        absent ? StreamExpectationStatus::SATISFIED
               : StreamExpectationStatus::TIMED_OUT,
        clients_->getExpectationStatus(0, id));
  }
}

TEST_F(KvStoreStreamClientsTest, DisconnectCannotSatisfyWithReplacementStream) {
  start(makeConfig(makeSubscriberGroup()));
  ASSERT_TRUE(waitForStreaming());

  auto spec = expectation();
  spec.absent() = true;
  const auto id = clients_->armExpectation(spec);
  fake_->complete(0);
  ASSERT_TRUE(waitForSubscriptions(0, 2));
  ASSERT_TRUE(waitForStreaming());
  fake_->publish(1, makePublication({"adj:node1"}));
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  EXPECT_EQ(
      StreamExpectationStatus::INTERRUPTED,
      clients_->getExpectationStatus(0, id));
  EXPECT_NE(id, clients_->armExpectation(spec));
  EXPECT_THROW(clients_->getExpectationStatus(0, id), std::invalid_argument);
}

TEST_F(KvStoreStreamClientsTest, RejectsUnsoundAbsenceObserver) {
  auto group = makeSubscriberGroup();
  group.keyPrefixes() = {"adj:"};
  start(makeConfig(group));
  ASSERT_TRUE(waitForStreaming());

  auto spec = expectation();
  spec.absent() = true;
  EXPECT_THROW(clients_->armExpectation(spec), std::invalid_argument);
  spec.absent() = false;
  spec.area() = "99";
  EXPECT_THROW(clients_->armExpectation(spec), std::invalid_argument);
}

TEST_F(KvStoreStreamClientsTest, SendsGroupFilter) {
  auto group = makeSubscriberGroup(2);
  group.keyPrefixes() = {"adj:", "prefix:"};
  group.senderId() = "scale-{id}";
  group.ignoreTtl() = false;
  start(makeConfig(group));
  ASSERT_TRUE(waitForSubscriptions(0, 1));
  ASSERT_TRUE(waitForSubscriptions(1, 1));

  std::vector<std::string> senderIds;
  for (const auto& filter : fake_->subscribeFilters()) {
    EXPECT_EQ(*group.keyPrefixes(), *filter.keys());
    EXPECT_FALSE(*filter.ignoreTtl());
    senderIds.push_back(filter.senderId().value_or(""));
  }
  EXPECT_THAT(senderIds, testing::UnorderedElementsAre("scale-0", "scale-1"));
  EXPECT_THAT(
      fake_->subscribeAreas(), testing::Each(std::set<std::string>{"0"}));
}

/*
 * A LOADSHEDDING reject counts as an end reason, and the subscriber
 * subscribes again after its reconnect delay.
 */
TEST_F(KvStoreStreamClientsTest, RetriesAfterLoadshedding) {
  start(makeConfig(makeSubscriberGroup()));
  ASSERT_TRUE(waitForSubscriptions(0, 1));
  fake_->setRejects(1);
  clients_->change([] {
    auto change = makeChange({0});
    change.reconnect() = true;
    return change;
  }());

  ASSERT_TRUE(waitForSubscriptions(0, 2));
  const auto stats = subscriber(0);
  EXPECT_EQ(3, *stats.subscribeAttempts());
  EXPECT_EQ(2, *stats.reconnects());
  const std::map<StreamEndReason, int32_t> expected{
      {StreamEndReason::CLIENT_CANCEL, 1}, {StreamEndReason::LOADSHEDDING, 1}};
  EXPECT_EQ(expected, *stats.endReasons());
}

/*
 * A completed stream ends with COMPLETED, and the subscriber subscribes
 * again with a new snapshot.
 */
TEST_F(KvStoreStreamClientsTest, SubscribesAgainAfterCompletion) {
  start(makeConfig(makeSubscriberGroup()));
  ASSERT_TRUE(waitForSubscriptions(0, 1));

  fake_->complete(0);

  ASSERT_TRUE(waitForSubscriptions(0, 2));
  const auto stats = subscriber(0);
  EXPECT_EQ(1, *stats.reconnects());
  const std::map<StreamEndReason, int32_t> expected{
      {StreamEndReason::COMPLETED, 1}};
  EXPECT_EQ(expected, *stats.endReasons());
  EXPECT_EQ(2, fake_->subscribeFilters().size());
}

/*
 * With a negative reconnect delay, a subscriber stops after its stream ends
 * and keeps the end reason.
 */
TEST_F(KvStoreStreamClientsTest, StopsWithoutReconnectDelay) {
  auto group = makeSubscriberGroup();
  group.reconnectDelayMs() = -1;
  start(makeConfig(group));
  ASSERT_TRUE(waitForSubscriptions(0, 1));

  fake_->complete(0);

  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STOPPED;
  }));
  EXPECT_EQ(StreamEndReason::COMPLETED, *subscriber(0).lastEndReason());
  EXPECT_EQ(1, fake_->subscribeFilters().size());
}

/*
 * A reconnect request cancels the stream and subscribes again without the
 * reconnect delay.
 */
TEST_F(KvStoreStreamClientsTest, ReconnectSkipsReconnectDelay) {
  auto group = makeSubscriberGroup();
  group.reconnectDelayMs() = 3600 * 1000;
  start(makeConfig(group));
  ASSERT_TRUE(waitForSubscriptions(0, 1));

  auto change = makeChange({0});
  change.reconnect() = true;
  clients_->change(change);

  ASSERT_TRUE(waitForSubscriptions(0, 2));
  EXPECT_EQ(StreamEndReason::CLIENT_CANCEL, *subscriber(0).lastEndReason());
}

/*
 * A stalled subscriber with no buffer grants no credit and reads nothing.
 * After resume, it reads the queued message.
 */
TEST_F(KvStoreStreamClientsTest, StalledSubscriberReadsAfterResume) {
  auto group = makeSubscriberGroup();
  group.stalled() = true;
  group.bufferSize() = 0;
  start(makeConfig(group));
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.subscriptions() == 1 &&
        *sub.state() == StreamSubscriberState::STALLED;
  }));

  fake_->publish(0, makePublication({"adj:a"}));
  EXPECT_EQ(0, *subscriber(0).messagesReceived());

  auto change = makeChange({0});
  change.stalled() = false;
  clients_->change(change);

  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  EXPECT_FALSE(*subscriber(0).stalled());
}

/*
 * A stalled subscriber that used its credit loses its stream at the Thrift
 * credit timeout and reports CREDIT_TIMEOUT after resume.
 */
TEST_F(KvStoreStreamClientsTest, ReportsCreditTimeout) {
  auto group = makeSubscriberGroup();
  group.stalled() = true;
  group.bufferSize() = 1;
  group.reconnectDelayMs() = -1;
  start(makeConfig(group), std::chrono::milliseconds(100));
  ASSERT_TRUE(waitForSubscriptions(0, 1));

  fake_->publish(0, makePublication({"adj:a"}));
  ASSERT_TRUE(fake_->waitStreamEnded());
  auto change = makeChange({0});
  change.stalled() = false;
  clients_->change(change);

  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STOPPED;
  }));
  const auto stats = subscriber(0);
  EXPECT_EQ(1, *stats.messagesReceived());
  EXPECT_EQ(StreamEndReason::CREDIT_TIMEOUT, *stats.lastEndReason());
}

// A change applies to the listed subscribers only.
TEST_F(KvStoreStreamClientsTest, ChangesListedSubscribers) {
  start(makeConfig(makeSubscriberGroup(2)));

  auto change = makeChange({1});
  change.readDelayMs() = 50;
  clients_->change(change);

  EXPECT_EQ(0, *subscriber(0).readDelayMs());
  EXPECT_EQ(50, *subscriber(1).readDelayMs());
}

// A change that names an unknown subscriber changes nothing.
TEST_F(KvStoreStreamClientsTest, ChangeRejectsUnknownSubscriber) {
  start(makeConfig(makeSubscriberGroup()));

  auto change = makeChange({0, 1});
  change.readDelayMs() = 50;
  EXPECT_THROW(clients_->change(change), std::invalid_argument);

  EXPECT_EQ(0, *subscriber(0).readDelayMs());
}

TEST_F(KvStoreStreamClientsTest, CancelsOneSubscriberOnSharedConnection) {
  auto group = makeSubscriberGroup(2);
  group.senderId() = "scale-{id}";
  group.connectionGroup() = "holders";
  start(makeConfig(group));
  ASSERT_TRUE(waitForStreaming());
  ASSERT_TRUE(waitForStreaming(1));
  const auto first = fake_->subscribePeerAddresses("scale-0");
  ASSERT_EQ(1, first.size());
  EXPECT_FALSE(first.front().empty());
  EXPECT_EQ(first, fake_->subscribePeerAddresses("scale-1"));

  auto cancel = makeChange({});
  cancel.cancel() = true;
  EXPECT_THROW(clients_->change(cancel), std::invalid_argument);
  cancel.ids() = {0};
  clients_->change(cancel);
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STOPPED;
  }));
  ASSERT_TRUE(fake_->waitStreamEnded());
  EXPECT_EQ(StreamEndReason::CLIENT_CANCEL, *subscriber(0).lastEndReason());
  fake_->publish(
      fake_->streamIndex("scale-1"), makePublication({"adj:healthy"}));
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  EXPECT_EQ(1, *subscriber(0).subscribeAttempts());
  EXPECT_EQ(1, *subscriber(1).subscribeAttempts());
}

TEST_F(KvStoreStreamClientsTest, RecoversAfterOverflowOnSameConnection) {
  auto group = makeSubscriberGroup(2);
  group.senderId() = "scale-{id}";
  group.retainConnectionOnOverflow() = true;
  group.captureInitialSnapshot() = true;
  start(makeConfig(group));
  ASSERT_TRUE(waitForStreaming());
  ASSERT_TRUE(waitForStreaming(1));

  auto recover = makeChange({0});
  recover.recoverOnSameConnection() = true;
  EXPECT_THROW(clients_->change(recover), std::invalid_argument);
  fake_->fail(
      fake_->streamIndex("scale-0"), "KvStore stream queue limit exceeded");
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::AWAITING_RECOVERY;
  }));
  EXPECT_EQ(
      StreamOverflowRecoveryStatus::READY,
      *clients_->getOverflowRecovery(0).status());
  EXPECT_EQ(1, *subscriber(0).subscribeAttempts());

  fake_->publish(
      fake_->streamIndex("scale-1"), makePublication({"adj:healthy"}));
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  const auto replacement = makePublication({"adj:replacement"});
  fake_->setInitialPublications({replacement});
  clients_->change(recover);
  ASSERT_TRUE(waitForSubscriptions(0, 2));
  const auto result = clients_->getOverflowRecovery(0);
  EXPECT_EQ(StreamOverflowRecoveryStatus::SUCCEEDED, *result.status());
  ASSERT_TRUE(result.nodeName());
  EXPECT_EQ("fake-node", *result.nodeName());
  ASSERT_TRUE(result.snapshot());
  EXPECT_EQ(
      StreamInitialSnapshotStatus::CAPTURED, *result.snapshot()->status());
  EXPECT_EQ(
      std::vector<thrift::Publication>{replacement},
      *result.snapshot()->publications());

  const auto addresses = fake_->subscribePeerAddresses("scale-0");
  ASSERT_EQ(2, addresses.size());
  EXPECT_FALSE(addresses.front().empty());
  EXPECT_EQ(addresses.front(), addresses.back());
  EXPECT_EQ(
      std::vector<std::string>{addresses.front()},
      fake_->nodeNameProbeAddresses());
  fake_->publish(
      fake_->streamIndex("scale-0"), makePublication({"adj:recovered"}));
  fake_->publish(
      fake_->streamIndex("scale-1"), makePublication({"adj:healthy-later"}));
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 2; }));
  EXPECT_EQ(1, *subscriber(1).subscriptions());
}

TEST_F(KvStoreStreamClientsTest, ReportsRejectedSameConnectionRecovery) {
  auto group = makeSubscriberGroup();
  group.senderId() = "scale-{id}";
  group.retainConnectionOnOverflow() = true;
  start(makeConfig(group));
  ASSERT_TRUE(waitForStreaming());
  fake_->fail(
      fake_->streamIndex("scale-0"), "KvStore stream queue limit exceeded");
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::AWAITING_RECOVERY;
  }));
  fake_->setRejects(1);
  auto recover = makeChange({0});
  recover.recoverOnSameConnection() = true;
  clients_->change(recover);
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STOPPED;
  }));
  const auto result = clients_->getOverflowRecovery(0);
  EXPECT_EQ(StreamOverflowRecoveryStatus::FAILED, *result.status());
  ASSERT_TRUE(result.error());
  EXPECT_THAT(*result.error(), testing::HasSubstr("too many subscribers"));
  EXPECT_EQ(2, *subscriber(0).subscribeAttempts());
  EXPECT_EQ(1, *subscriber(0).subscriptions());
}

TEST_F(KvStoreStreamClientsTest, ObservesFibRoutesAndRecoversDetailedStream) {
  startServer();
  const auto before = fibRoute("2001:db8:1::", {"fe80::1"});
  thrift::RouteDatabase normalSnapshot;
  normalSnapshot.unicastRoutes() = {before};
  thrift::RouteDatabaseDetail detailSnapshot;
  detailSnapshot.unicastRoutes() = {detailRoute(before)};
  fake_->setFibSnapshots(normalSnapshot, detailSnapshot);

  thrift::StreamSubscriberGroup normal;
  normal.kind() = StreamSubscriberKind::FIB;
  normal.captureInitialSnapshot() = true;
  thrift::StreamSubscriberGroup detail = normal;
  detail.kind() = StreamSubscriberKind::FIB_DETAIL;
  detail.bufferSize() = 0;
  detail.stalled() = true;
  detail.retainConnectionOnOverflow() = true;
  auto config = makeConfig(normal);
  config.subscribers()->push_back(detail);
  startClients(config);
  ASSERT_TRUE(waitForStreaming());
  ASSERT_TRUE(waitForSubscriber(1, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STALLED;
  }));

  auto first = clients_->getInitialSnapshot(0);
  auto second = clients_->getInitialSnapshot(1);
  EXPECT_EQ(StreamInitialSnapshotStatus::CAPTURED, *first.status());
  EXPECT_EQ(StreamInitialSnapshotStatus::CAPTURED, *second.status());
  ASSERT_TRUE(first.fib());
  ASSERT_TRUE(second.fibDetail());
  EXPECT_EQ(normalSnapshot, *first.fib());
  EXPECT_EQ(detailSnapshot, *second.fibDetail());

  const auto added = fibRoute("2001:db8:2::", {"fe80::1", "fe80::2"});
  thrift::RouteDatabaseDelta add;
  add.unicastRoutesToUpdate() = {added};
  thrift::RouteDatabaseDelta remove;
  remove.unicastRoutesToDelete() = {*before.dest()};
  thrift::FibStreamDelta expectedAdd;
  expectedAdd.set_fib(add);
  thrift::FibStreamDelta expectedRemove;
  expectedRemove.set_fib(remove);
  thrift::FibStreamSequenceExpectation expect;
  expect.subscriberId() = 1;
  expect.timeoutMs() = 10000;
  expect.deltas() = {expectedAdd, expectedRemove};
  EXPECT_THROW(
      clients_->armFibSequenceExpectation(expect), std::invalid_argument);
  expect.subscriberId() = 0;
  const auto normalId = clients_->armFibSequenceExpectation(expect);

  std::reverse(
      add.unicastRoutesToUpdate()->front().nextHops()->begin(),
      add.unicastRoutesToUpdate()->front().nextHops()->end());
  fake_->publishFib(add);
  fake_->publishFib(remove);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 2; }));
  EXPECT_EQ(
      StreamExpectationStatus::SATISFIED,
      clients_->getExpectationStatus(0, normalId));

  fake_->overflowFibDetail();
  auto resume = makeChange({1});
  resume.stalled() = false;
  clients_->change(resume);
  ASSERT_TRUE(waitForSubscriber(1, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::AWAITING_RECOVERY;
  }));
  EXPECT_EQ(1, *subscriber(0).subscriptions());
  EXPECT_EQ(StreamEndReason::OVERFLOW, *subscriber(1).lastEndReason());

  detailSnapshot.unicastRoutes() = {detailRoute(added)};
  fake_->setFibSnapshots(normalSnapshot, detailSnapshot);
  auto recover = makeChange({1});
  recover.recoverOnSameConnection() = true;
  clients_->change(recover);
  ASSERT_TRUE(waitForSubscriptions(1, 2));
  const auto recovery = clients_->getOverflowRecovery(1);
  EXPECT_EQ(StreamOverflowRecoveryStatus::SUCCEEDED, *recovery.status());
  ASSERT_TRUE(recovery.snapshot());
  ASSERT_TRUE(recovery.snapshot()->fibDetail());
  EXPECT_EQ(detailSnapshot, *recovery.snapshot()->fibDetail());
  const auto addresses = fake_->detailPeerAddresses();
  ASSERT_EQ(2, addresses.size());
  EXPECT_FALSE(addresses.front().empty());
  EXPECT_EQ(addresses.front(), addresses.back());
  EXPECT_EQ(
      std::vector<std::string>{addresses.front()},
      fake_->nodeNameProbeAddresses());

  auto detailedRoute = detailRoute(added);
  thrift::RouteDatabaseDeltaDetail detailDelta;
  detailDelta.unicastRoutesToUpdate() = {detailedRoute};
  thrift::FibStreamDelta expectedDetail;
  expectedDetail.set_fibDetail(detailDelta);
  expect.subscriberId() = 1;
  expect.deltas() = {expectedDetail};
  const auto detailId = clients_->armFibSequenceExpectation(expect);
  fake_->publishFibDetail(detailDelta);
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 1; }));
  EXPECT_EQ(
      StreamExpectationStatus::SATISFIED,
      clients_->getExpectationStatus(1, detailId));

  const auto wrongHopId = clients_->armFibSequenceExpectation(expect);
  detailDelta.unicastRoutesToUpdate()
      ->front()
      .unicastRoute()
      ->nextHops()
      ->front()
      .address()
      ->ifName() = "eth2";
  fake_->publishFibDetail(detailDelta);
  ASSERT_TRUE(waitForSubscriber(
      1, [](const auto& sub) { return *sub.messagesReceived() == 2; }));
  EXPECT_EQ(
      StreamExpectationStatus::UNEXPECTED_EVENT,
      clients_->getExpectationStatus(1, wrongHopId));
  auto cancel = makeChange({1});
  cancel.cancel() = true;
  clients_->change(cancel);
  ASSERT_TRUE(waitForSubscriber(1, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STOPPED;
  }));
  fake_->publishFib(add);
  ASSERT_TRUE(waitForSubscriber(
      0, [](const auto& sub) { return *sub.messagesReceived() == 3; }));
  EXPECT_EQ(1, *subscriber(0).subscriptions());
}

// A poller sends its filter and records each response.
TEST_F(KvStoreStreamClientsTest, PollerRecordsResponses) {
  thrift::StreamPollerGroup group;
  group.keyPrefixes() = {"adj:"};
  group.intervalMs() = 0;
  group.senderId() = "poll-{id}";
  thrift::StreamClientsConfig config;
  config.pollers() = {group};
  start(config);

  ASSERT_TRUE(waitForStats(
      [](const auto& stats) { return *stats.pollers()->at(0).polls() >= 2; }));
  const auto stats = clients_->getStats().pollers()->at(0);
  EXPECT_EQ(0, *stats.errors());
  EXPECT_EQ(2, *stats.lastKeys());
  EXPECT_EQ(compactSize(snapshot_), *stats.lastBytes());
  const auto filter = fake_->pollFilters().at(0);
  EXPECT_EQ(*group.keyPrefixes(), *filter.keys());
  EXPECT_EQ("poll-0", filter.senderId().value_or(""));
}

/*
 * Clients that start before the DUT serves count CONNECTION ends, then
 * subscribe once the DUT comes up.
 */
TEST_F(KvStoreStreamClientsTest, SubscribesOnceTheDutComesUp) {
  startServer();
  const auto port = server_->getPort();
  stopServer();
  auto group = makeSubscriberGroup();
  group.reconnectDelayMs() = 50;
  auto config = makeConfig(group);
  config.dut()->host() = "::1";
  config.dut()->port() = port;
  startClients(config);
  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return sub.endReasons()->count(StreamEndReason::CONNECTION) > 0;
  }));

  startServer(port);

  ASSERT_TRUE(waitForSubscriptions(0, 1));
  EXPECT_GE(*subscriber(0).reconnects(), 1);
}

// The DUT counters come from the DUT of the clients, without a session.
TEST_F(KvStoreStreamClientsTest, ReadsDutCounters) {
  start(makeConfig(makeSubscriberGroup(0)));

  const auto counters = clients_->getDutCounters("^subscribers\\.kvstore");

  ASSERT_TRUE(counters.hasValue());
  const std::map<std::string, int64_t> expected{{"subscribers.kvstore", 1}};
  EXPECT_EQ(expected, *counters);
  EXPECT_THAT(
      fake_->counterRegexes(), testing::ElementsAre("^subscribers\\.kvstore"));
}

// A DUT that does not serve fails the counter read.
TEST_F(KvStoreStreamClientsTest, DutCountersFailWhileTheDutIsDown) {
  start(makeConfig(makeSubscriberGroup(0)));
  stopServer();

  EXPECT_TRUE(clients_->getDutCounters("").hasException());
}

namespace {

thrift::StreamClientsConfig
makeConfigWithDut(const thrift::StreamSubscriberGroup& group) {
  auto config = makeConfig(group);
  config.dut()->host() = "::1";
  return config;
}

} // namespace

TEST(KvStoreStreamClientsConfigTest, RejectsNegativeCount) {
  auto group = makeSubscriberGroup();
  group.count() = -1;
  EXPECT_THROW(
      KvStoreStreamClients{makeConfigWithDut(group)}, std::invalid_argument);
}

TEST(KvStoreStreamClientsConfigTest, RejectsUnsetDutHost) {
  EXPECT_THROW(
      KvStoreStreamClients{makeConfig(makeSubscriberGroup())},
      std::invalid_argument);
}

TEST(KvStoreStreamClientsConfigTest, RejectsInvalidDutPort) {
  auto config = makeConfigWithDut(makeSubscriberGroup());
  config.dut()->port() = 0;
  EXPECT_THROW(KvStoreStreamClients{config}, std::invalid_argument);
}

/*
 * Open/R closes a stream with an error message per cause; the subscriber
 * reports the matching end reason.
 */
class KvStoreStreamClientsErrorTest
    : public KvStoreStreamClientsTest,
      public testing::WithParamInterface<
          std::pair<std::string, StreamEndReason>> {};

TEST_P(KvStoreStreamClientsErrorTest, ReportsServerError) {
  const auto& [message, reason] = GetParam();
  auto group = makeSubscriberGroup();
  group.reconnectDelayMs() = -1;
  start(makeConfig(group));
  ASSERT_TRUE(waitForSubscriptions(0, 1));

  fake_->fail(0, message);

  ASSERT_TRUE(waitForSubscriber(0, [](const auto& sub) {
    return *sub.state() == StreamSubscriberState::STOPPED;
  }));
  EXPECT_EQ(reason, *subscriber(0).lastEndReason());
}

INSTANTIATE_TEST_SUITE_P(
    OpenrStreamErrors,
    KvStoreStreamClientsErrorTest,
    testing::Values(
        std::make_pair(
            "KvStore stream queue limit of 33554432 bytes exceeded",
            StreamEndReason::OVERFLOW),
        std::make_pair(
            "KvStore stream total budget of 268435456 bytes exceeded",
            StreamEndReason::BUDGET),
        std::make_pair("publisher terminated", StreamEndReason::SHUTDOWN),
        std::make_pair("unexpected failure", StreamEndReason::OTHER)));

class ClassifyEndTest
    : public testing::TestWithParam<
          std::pair<folly::exception_wrapper, StreamEndReason>> {};

TEST_P(ClassifyEndTest, MapsExceptionToReason) {
  const auto& [ew, reason] = GetParam();
  EXPECT_EQ(reason, KvStoreStreamClients::classifyEnd(ew));
}

INSTANTIATE_TEST_SUITE_P(
    ClientErrors,
    ClassifyEndTest,
    testing::Values(
        std::make_pair(
            folly::make_exception_wrapper<
                apache::thrift::transport::TTransportException>(
                apache::thrift::transport::TTransportException::NOT_OPEN,
                "Connection refused"),
            StreamEndReason::CONNECTION),
        std::make_pair(
            folly::make_exception_wrapper<folly::OperationCancelled>(),
            StreamEndReason::CLIENT_CANCEL),
        std::make_pair(
            folly::make_exception_wrapper<
                apache::thrift::TApplicationException>(
                apache::thrift::TApplicationException::LOADSHEDDING,
                "too many subscribers"),
            StreamEndReason::LOADSHEDDING),
        std::make_pair(
            folly::make_exception_wrapper<std::system_error>(
                std::make_error_code(std::errc::host_unreachable),
                "Failed to resolve address"),
            StreamEndReason::CONNECTION),
        std::make_pair(
            folly::make_exception_wrapper<
                apache::thrift::TApplicationException>(
                apache::thrift::TApplicationException::INTERRUPTION,
                "server closing connection"),
            StreamEndReason::CONNECTION)));

} // namespace openr
