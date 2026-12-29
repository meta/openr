/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/Collect.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using ScopedKey = std::pair<std::string, std::string>;
using Values = std::map<ScopedKey, thrift::Value>;
constexpr auto kStreamTimeout = 20s;
constexpr std::chrono::milliseconds kRpcTimeout{5000};
constexpr char kAreaA[] = "A";
constexpr char kAreaB[] = "B";
constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kShared[] = "stream:shared";
constexpr char kBoundary[] = "stream:boundary";
constexpr char kMarker[] = "stream:marker";

Topology
makeTopology(bool limits, std::int32_t& kvPort) {
  NodeOptions router;
  router.areas = {kAreaA, kAreaB};
  router.customizeConfig = [limits, &kvPort](thrift::OpenrConfig& config) {
    config.enable_ctrl_thrift_server_limits() = limits;
    kvPort = config.thrift_server()->kvstore_peer_port().value();
  };
  return TopologyBuilder{"kvstore-stream"}.realNode("dut", router).build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeout.count()));
  channel->setTimeout(kRpcTimeout.count());
  return channel;
}

struct Batch {
  Values values;
  std::set<ScopedKey> expired;

  void
  add(const thrift::Publication& publication) {
    for (const auto& [key, value] : *publication.keyVals()) {
      values.insert_or_assign(ScopedKey{*publication.area(), key}, value);
    }
    for (const auto& key : *publication.expiredKeys()) {
      expired.emplace(*publication.area(), key);
    }
  }
};

class Subscriber {
 public:
  Subscriber(const char* name, std::uint16_t port) : name{name}, port_{port} {}
  ~Subscriber() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this] {
      stream_.reset();
      client_.reset();
    });
  }

  folly::coro::movable_task<Batch>
  subscribe(thrift::KeyDumpParams filter, std::set<std::string> areas) {
    co_return co_await co_withExecutor(
        thread_.getEventBase(), open(std::move(filter), std::move(areas)));
  }

  folly::coro::movable_task<Batch>
  through(ScopedKey marker, bool expiry = false) {
    co_return co_await co_withExecutor(
        thread_.getEventBase(),
        folly::coro::timeout(
            readThrough(std::move(marker), expiry), kStreamTimeout));
  }

  const char* const name;

 private:
  folly::coro::movable_task<Batch>
  open(thrift::KeyDumpParams filter, std::set<std::string> areas) {
    client_ =
        std::make_unique<CtrlClient>(connect(*thread_.getEventBase(), port_));
    auto reply = co_await folly::coro::timeout(
        client_->co_subscribeAndGetAreaKvStores(filter, areas), kRpcTimeout);
    stream_.emplace(std::move(reply.stream).toAsyncGenerator());
    Batch snapshot;
    for (const auto& publication : reply.response) {
      snapshot.add(publication);
    }
    co_return snapshot;
  }

  folly::coro::movable_task<Batch>
  readThrough(ScopedKey marker, bool expiry) {
    Batch batch;
    while (auto next = co_await stream_->next()) {
      batch.add(*next);
      const bool seen = expiry ? batch.expired.contains(marker)
                               : batch.values.contains(marker);
      if (seen) {
        co_return batch;
      }
    }
    throw std::runtime_error(
        std::string{name} + " missed " + marker.first + ":" + marker.second);
  }

  const std::uint16_t port_;
  folly::ScopedEventBaseThread thread_;
  std::unique_ptr<CtrlClient> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::Publication&&>> stream_;
};

void
publish(KvClient& dut, const std::string& area, thrift::KeyVals values) {
  thrift::KeySetParams params;
  params.keyVals() = std::move(values);
  thrift::SetKeyValsResult result;
  dut.sync_setKvStoreKeyValues(result, params, area);
  EXPECT_TRUE(result.noMergeReasons()->empty()) << area;
}

thrift::KeyDumpParams
regexFilter() {
  thrift::KeyDumpParams filter;
  filter.keys() = {"^stream:.*$"};
  return filter;
}

void
expectValues(
    const Subscriber& subscriber, const Values& expected, const Batch& actual) {
  SCOPED_TRACE(subscriber.name);
  EXPECT_EQ(expected, actual.values);
  EXPECT_TRUE(actual.expired.empty());
}

folly::coro::movable_task<void>
publishBoundary(KvClient& wire, thrift::Value a, thrift::Value b) {
  publish(wire, kAreaA, {{kBoundary, std::move(a)}});
  publish(wire, kAreaB, {{kBoundary, std::move(b)}});
  co_return;
}

class KvStoreStreamE2ETest : public testing::TestWithParam<bool> {};

CO_TEST_P(KvStoreStreamE2ETest, SnapshotsAndLiveUpdatesKeepAreasSeparate) {
  std::int32_t port{0};
  OpenrE2eLab lab{makeTopology(GetParam(), port)};
  lab.start();
  CO_ASSERT_GT(port, 0);
  folly::EventBase eventBase;
  KvClient wire{connect(eventBase, static_cast<std::uint16_t>(port))};
  const auto a = createThriftValue(1, kAlpha, "snapshot-a");
  const auto b = createThriftValue(1, kBeta, "snapshot-b");
  publish(wire, kAreaA, {{kShared, a}});
  publish(wire, kAreaB, {{kShared, b}});

  Subscriber selected{"area A", lab.controlPort()};
  Subscriber both{"areas A and B", lab.controlPort()};
  expectValues(
      selected,
      {{{kAreaA, kShared}, a}},
      co_await selected.subscribe(regexFilter(), {kAreaA}));
  const auto edgeA = createThriftValue(1, kAlpha, "handoff-a");
  const auto edgeB = createThriftValue(1, kBeta, "handoff-b");
  auto [snapshot, ignored] = co_await folly::coro::collectAll(
      both.subscribe(regexFilter(), {kAreaA, kAreaB}),
      publishBoundary(wire, edgeA, edgeB));
  CO_ASSERT_TRUE(snapshot.values.contains({kAreaA, kShared}));
  CO_ASSERT_TRUE(snapshot.values.contains({kAreaB, kShared}));

  const auto liveA = createThriftValue(1, kAlpha, "live-a");
  const auto liveB = createThriftValue(1, kBeta, "live-b");
  publish(wire, kAreaB, {{kMarker, liveB}});
  publish(wire, kAreaA, {{kMarker, liveA}});
  auto selectedLive = co_await selected.through({kAreaA, kMarker});
  if (const auto duplicate = selectedLive.values.extract({kAreaA, kShared});
      duplicate) {
    EXPECT_EQ(a, duplicate.mapped());
  }
  expectValues(
      selected,
      {{{kAreaA, kBoundary}, edgeA}, {{kAreaA, kMarker}, liveA}},
      selectedLive);
  const auto live = co_await both.through({kAreaA, kMarker});
  for (const auto& [key, value] : live.values) {
    auto [it, inserted] = snapshot.values.emplace(key, value);
    if (!inserted) {
      EXPECT_EQ(it->second, value) << key.first << ":" << key.second;
    }
  }
  expectValues(
      both,
      {{{kAreaA, kShared}, a},
       {{kAreaB, kShared}, b},
       {{kAreaA, kBoundary}, edgeA},
       {{kAreaB, kBoundary}, edgeB},
       {{kAreaA, kMarker}, liveA},
       {{kAreaB, kMarker}, liveB}},
      snapshot);
}

void
expectFiniteValue(
    const Subscriber& subscriber,
    Batch event,
    thrift::Value expected,
    Values otherValues = {}) {
  SCOPED_TRACE(subscriber.name);
  const ScopedKey key{kAreaA, "stream:finite"};
  ASSERT_EQ(1, event.values.count(key));
  auto& actual = event.values.at(key);
  EXPECT_GT(*actual.ttl(), 0);
  EXPECT_LE(*actual.ttl(), *expected.ttl());
  actual.ttl() = *expected.ttl();
  otherValues.emplace(key, std::move(expected));
  expectValues(subscriber, otherValues, event);
}

CO_TEST_P(KvStoreStreamE2ETest, FiltersSnapshotRefreshAndExpiry) {
  std::int32_t port{0};
  OpenrE2eLab lab{makeTopology(GetParam(), port)};
  lab.start();
  CO_ASSERT_GT(port, 0);
  folly::EventBase eventBase;
  KvClient wire{connect(eventBase, static_cast<std::uint16_t>(port))};
  const auto match = createThriftValue(1, kAlpha, "matches both");
  const auto other = createThriftValue(1, kBeta, "other originator");
  {
    Subscriber seed{"snapshot seed", lab.controlPort()};
    co_await seed.subscribe(regexFilter(), {kAreaA});
    publish(
        wire,
        kAreaA,
        {{"stream:both", match},
         {"stream:regex", other},
         {"outside:originator", match},
         {"outside:neither", other}});
    co_await seed.through({kAreaA, "stream:both"});
  }
  auto filter = regexFilter();
  filter.originatorIds() = {kAlpha};
  filter.ignoreTtl() = false;
  filter.oper() = thrift::FilterOperator::AND;
  Subscriber andSub{"AND", lab.controlPort()};
  expectValues(
      andSub,
      {{{kAreaA, "stream:both"}, match}},
      co_await andSub.subscribe(filter, {kAreaA}));
  filter.oper() = thrift::FilterOperator::OR;
  Subscriber orSub{"OR", lab.controlPort()};
  expectValues(
      orSub,
      {{{kAreaA, "stream:both"}, match},
       {{kAreaA, "stream:regex"}, other},
       {{kAreaA, "outside:originator"}, match}},
      co_await orSub.subscribe(filter, {kAreaA}));
  filter.oper() = thrift::FilterOperator::AND;
  filter.ignoreTtl() = true;
  filter.doNotPublishValue() = true;
  Subscriber metaSub{"metadata, no TTL-only updates", lab.controlPort()};
  auto metadata = match;
  metadata.value().reset();
  expectValues(
      metaSub,
      {{{kAreaA, "stream:both"}, metadata}},
      co_await metaSub.subscribe(filter, {kAreaA}));

  const ScopedKey finite{kAreaA, "stream:finite"};
  const auto value = createThriftValue(1, kAlpha, "finite", 15'000);
  publish(
      wire,
      kAreaA,
      {{finite.second, value},
       {"stream:live-regex", other},
       {"outside:live-originator", match},
       {"outside:live-neither", other}});
  metadata = value;
  metadata.value().reset();
  expectFiniteValue(andSub, co_await andSub.through(finite), value);
  expectFiniteValue(
      orSub,
      co_await orSub.through(finite),
      value,
      {{{kAreaA, "stream:live-regex"}, other},
       {{kAreaA, "outside:live-originator"}, match}});
  expectFiniteValue(metaSub, co_await metaSub.through(finite), metadata);

  thrift::Value refresh;
  refresh.version() = 1;
  refresh.originatorId() = kAlpha;
  refresh.ttl() = 5'000;
  refresh.ttlVersion() = 1;
  publish(wire, kAreaA, {{finite.second, refresh}});
  publish(wire, kAreaA, {{kMarker, match}});
  expectFiniteValue(andSub, co_await andSub.through(finite), refresh);
  expectFiniteValue(orSub, co_await orSub.through(finite), refresh);
  metadata = match;
  metadata.value().reset();
  expectValues(
      metaSub,
      {{{kAreaA, kMarker}, metadata}},
      co_await metaSub.through({kAreaA, kMarker}));

  for (auto* sub : {&andSub, &orSub, &metaSub}) {
    const auto expired = co_await sub->through(finite, /*expiry=*/true);
    EXPECT_EQ(std::set<ScopedKey>{finite}, expired.expired) << sub->name;
    EXPECT_EQ(sub == &metaSub ? 0 : 1, expired.values.count({kAreaA, kMarker}))
        << sub->name;
  }
}

INSTANTIATE_TEST_SUITE_P(
    CtrlStreamMode,
    KvStoreStreamE2ETest,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "Bounded" : "Legacy";
    });

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
