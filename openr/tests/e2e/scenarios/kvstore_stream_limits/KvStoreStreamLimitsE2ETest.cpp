/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstddef>
#include <cstdint>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/GtestHelpers.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/init/Init.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp/TApplicationException.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>

#include <openr/common/Constants.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using Client = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using AppError = apache::thrift::TApplicationException;
using Generator = folly::coro::AsyncGenerator<thrift::Publication&&>;
using Ids = std::set<std::int64_t>;
constexpr std::chrono::milliseconds kRpcTimeout{5'000};
constexpr char kDut[] = "kvstore-stream-limits-dut";
constexpr char kArea[] = "0";
constexpr char kState[] = "limits:state";
constexpr char kHolder[] = "limits:holder";
constexpr char kStateFilter[] = "^limits:state$";
constexpr char kQueueFilter[] = "^limits:(state|queued:[0-9]+)$";

Topology
makeTopology() {
  NodeOptions node;
  node.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_ctrl_thrift_server_limits() = true;
  };
  return TopologyBuilder{"kvstore-stream-limits"}.realNode(kDut, node).build();
}

Client
connect(folly::EventBase& eb, std::uint16_t port) {
  auto socket =
      folly::AsyncSocket::newSocket(&eb, "::1", port, kRpcTimeout.count());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeout.count());
  return Client{std::move(channel)};
}

thrift::KeyDumpParams
filter(std::string regex) {
  thrift::KeyDumpParams params;
  params.keys() = {std::move(regex)};
  return params;
}

folly::coro::movable_task<void>
publish(Client& client, thrift::KeyVals values) {
  thrift::KeySetParams params;
  params.keyVals() = std::move(values);
  co_await client.co_setKvStoreKeyVals(params, kArea);
}

folly::coro::movable_task<Ids>
subscriberIds(Client& observer) {
  auto subscribers = co_await observer.co_getSubscriberInfo(
      static_cast<std::int64_t>(thrift::StreamSubscriberType::KVSTORE));
  Ids ids;
  for (const auto& info : subscribers) {
    ids.insert(*info.subscriber_id());
  }
  co_return ids;
}

folly::coro::movable_task<Ids>
awaitRemoval(Client& observer, std::int64_t id) {
  const auto deadline = std::chrono::steady_clock::now() + kRpcTimeout;
  do {
    auto ids = co_await subscriberIds(observer);
    if (!ids.contains(id)) {
      co_return ids;
    }
  } while (std::chrono::steady_clock::now() < deadline);
  throw std::runtime_error(
      "Subscriber remained registered: " + std::to_string(id));
}

class StreamObserver {
 public:
  explicit StreamObserver(std::string name) : name{std::move(name)} {}

  folly::coro::movable_task<void>
  open(
      Client& client,
      std::string regex,
      std::int32_t credit = 1,
      std::optional<thrift::KeyVals> expected = std::nullopt) {
    apache::thrift::RpcOptions options;
    options.setChunkBufferSize(credit);
    const std::set<std::string> areas{kArea};
    const auto params = filter(std::move(regex));
    auto reply =
        co_await client.co_subscribeAndGetAreaKvStores(options, params, areas);
    EXPECT_EQ(1, reply.response.size()) << name;
    const auto& snapshot = reply.response.at(0);
    EXPECT_EQ(kArea, *snapshot.area()) << name;
    EXPECT_TRUE(snapshot.expiredKeys()->empty()) << name;
    if (expected) {
      EXPECT_EQ(*expected, *snapshot.keyVals()) << name;
    }
    /* Zero credit delays server-side streaming until the first next(). */
    reader_.emplace(std::move(reply.stream).toAsyncGenerator());
  }

  folly::coro::movable_task<void>
  expectNext(const std::string& key, const thrift::Value& value) {
    auto next = co_await folly::coro::timeout(reader_->next(), kRpcTimeout);
    CO_ASSERT_TRUE(next.has_value()) << name;
    EXPECT_EQ(kArea, *next->area()) << name;
    EXPECT_EQ((thrift::KeyVals{{key, value}}), *next->keyVals()) << name;
    EXPECT_TRUE(next->expiredKeys()->empty()) << name;
  }

  folly::coro::movable_task<void>
  expectQueueLimit() {
    auto next = co_await folly::coro::co_awaitTry(
        folly::coro::timeout(reader_->next(), kRpcTimeout));
    CO_ASSERT_TRUE(next.hasException()) << name;
    const auto message = "KvStore stream queue limit of " +
        std::to_string(Constants::kKvStoreStreamQueueMaxBytes) +
        " bytes exceeded";
    const auto error = next.exception().what().toStdString();
    EXPECT_NE(std::string::npos, error.find(message)) << name << ": " << error;
  }

  void
  cancel() {
    reader_.reset();
  }

  const std::string name;

 private:
  std::optional<Generator> reader_;
};

folly::coro::movable_task<void>
expectRejected(Client& client, std::string_view reason) {
  apache::thrift::RpcOptions options;
  options.setChunkBufferSize(0);
  const std::set<std::string> areas{kArea};
  auto result =
      co_await folly::coro::co_awaitTry(client.co_subscribeAndGetAreaKvStores(
          options, filter(kStateFilter), areas));
  CO_ASSERT_TRUE(result.hasException<AppError>()) << "contender";
  const auto* error = result.exception().get_exception<AppError>();
  EXPECT_EQ(AppError::LOADSHEDDING, error->getType()) << "contender";
  const auto expected =
      "KvStore stream admission limit reached: " + std::string{reason} + " (";
  const std::string_view message{error->what()};
  EXPECT_TRUE(message.starts_with(expected)) << "contender: " << message;
  EXPECT_EQ(kDut, co_await client.co_getMyNodeName()) << "contender connection";
}

folly::coro::movable_task<void>
checkSnapshotGate(folly::EventBase& eb, std::uint16_t port) {
  auto rpc = connect(eb, port);
  auto controlClient = connect(eb, port);
  auto contender = connect(eb, port);
  StreamObserver control{"active control"};
  co_await control.open(controlClient, kStateFilter);
  const auto initial = createThriftValue(1, kDut, "initial");
  const thrift::KeyVals seeded{{kState, initial}};
  co_await publish(rpc, seeded);
  co_await control.expectNext(kState, initial);

  constexpr auto cap = Constants::kKvStoreStreamMaxSnapshotsInFlight;
  std::vector<StreamObserver> pending;
  for (std::size_t i = 0; i < cap; ++i) {
    auto& observer =
        pending.emplace_back("snapshot holder " + std::to_string(i));
    co_await observer.open(contender, kStateFilter, /*credit=*/0, seeded);
  }
  const auto before = co_await subscriberIds(rpc);
  CO_ASSERT_EQ(1 + cap, before.size());
  co_await expectRejected(contender, "snapshots in flight");
  EXPECT_EQ(before, co_await subscriberIds(rpc));

  const auto newer = createThriftValue(2, kDut, "after rejection");
  co_await publish(rpc, {{kState, newer}});
  co_await control.expectNext(kState, newer);
  co_await pending.front().expectNext(kState, newer);
  EXPECT_EQ(before, co_await subscriberIds(rpc));

  StreamObserver replacement{"new snapshot after first credit"};
  co_await replacement.open(
      contender, kStateFilter, /*credit=*/0, thrift::KeyVals{{kState, newer}});
  EXPECT_EQ(before.size() + 1, (co_await subscriberIds(rpc)).size());
  const auto live = createThriftValue(3, kDut, "after admission");
  co_await publish(rpc, {{kState, live}});
  co_await replacement.expectNext(kState, live);
  co_await control.expectNext(kState, live);
}

folly::coro::movable_task<void>
checkSubscriberCap(folly::EventBase& eb, std::uint16_t port) {
  auto rpc = connect(eb, port);
  auto controlClient = connect(eb, port);
  auto contender = connect(eb, port);
  StreamObserver control{"active control"};
  co_await control.open(controlClient, kStateFilter);
  const auto initial = createThriftValue(1, kDut, "initial");
  co_await publish(rpc, {{kState, initial}});
  co_await control.expectNext(kState, initial);

  std::vector<StreamObserver> holders;
  std::int64_t lastId{-1};
  for (std::size_t i = 1; i < Constants::kKvStoreStreamMaxSubscribers; ++i) {
    auto& observer = holders.emplace_back("active holder " + std::to_string(i));
    const auto before = co_await subscriberIds(rpc);
    co_await observer.open(contender, "^limits:holder$");
    const auto marker = createThriftValue(
        static_cast<std::int64_t>(i), kDut, "hold subscriber slot");
    co_await publish(rpc, {{kHolder, marker}});
    co_await observer.expectNext(kHolder, marker);
    auto added = co_await subscriberIds(rpc);
    for (const auto id : before) {
      CO_ASSERT_EQ(1, added.erase(id));
    }
    CO_ASSERT_EQ(1, added.size());
    lastId = *added.begin();
  }
  auto full = co_await subscriberIds(rpc);
  CO_ASSERT_EQ(Constants::kKvStoreStreamMaxSubscribers, full.size());
  co_await expectRejected(contender, "subscribers");
  EXPECT_EQ(full, co_await subscriberIds(rpc));

  const auto newer = createThriftValue(2, kDut, "at subscriber cap");
  co_await publish(rpc, {{kState, newer}});
  co_await control.expectNext(kState, newer);
  holders.back().cancel();
  full.erase(lastId);
  EXPECT_EQ(full, co_await awaitRemoval(rpc, lastId));
  StreamObserver replacement{"contender after named cancellation"};
  co_await replacement.open(
      contender, kStateFilter, /*credit=*/1, thrift::KeyVals{{kState, newer}});
  const auto resumed = co_await subscriberIds(rpc);
  EXPECT_EQ(full.size() + 1, resumed.size());
  EXPECT_FALSE(resumed.contains(lastId));
  for (const auto id : full) {
    EXPECT_TRUE(resumed.contains(id));
  }
  const auto live = createThriftValue(3, kDut, "after cancellation");
  co_await publish(rpc, {{kState, live}});
  co_await replacement.expectNext(kState, live);
  co_await control.expectNext(kState, live);
}

folly::coro::movable_task<void>
checkQueueRollover(folly::EventBase& eb, std::uint16_t port) {
  auto rpc = connect(eb, port);
  auto controlClient = connect(eb, port);
  auto slowClient = connect(eb, port);
  StreamObserver control{"active control"};
  co_await control.open(controlClient, kStateFilter);
  const auto controlIds = co_await subscriberIds(rpc);
  CO_ASSERT_EQ(1, controlIds.size());
  StreamObserver stalled{"zero-credit subscriber"};
  co_await stalled.open(slowClient, kQueueFilter, /*credit=*/0);
  auto stalledIds = co_await subscriberIds(rpc);
  CO_ASSERT_EQ(1, stalledIds.erase(*controlIds.begin()));
  CO_ASSERT_EQ(1, stalledIds.size());

  /* Cross only the per-stream bound, with one stalled reader and no peers. */
  constexpr std::size_t kPayloadBytes = 1 << 20;
  constexpr auto kCount =
      Constants::kKvStoreStreamQueueMaxBytes / kPayloadBytes + 1;
  static_assert(kCount <= 40);
  const auto large =
      createThriftValue(1, kDut, std::string(kPayloadBytes, 'q'));
  const auto compact = createThriftValue(2, kDut, "current");
  thrift::KeyVals current;
  for (std::size_t i = 0; i < kCount; ++i) {
    const auto key = "limits:queued:" + std::to_string(i);
    co_await publish(rpc, {{key, large}});
    current.emplace(key, compact);
  }
  EXPECT_EQ(controlIds, co_await awaitRemoval(rpc, *stalledIds.begin()));
  co_await stalled.expectQueueLimit();
  stalled.cancel();
  EXPECT_EQ(kDut, co_await slowClient.co_getMyNodeName());

  const auto marker = createThriftValue(1, kDut, "after rollover");
  current.emplace(kState, marker);
  co_await publish(rpc, current);
  co_await control.expectNext(kState, marker);
  StreamObserver recovered{"recovered subscriber"};
  co_await recovered.open(slowClient, kQueueFilter, /*credit=*/1, current);
  const auto live = createThriftValue(2, kDut, "after resubscribe");
  co_await publish(rpc, {{kState, live}});
  co_await recovered.expectNext(kState, live);
  co_await control.expectNext(kState, live);
}

using Scenario =
    folly::coro::movable_task<void> (*)(folly::EventBase&, std::uint16_t);

folly::coro::movable_task<void>
run(Scenario scenario) {
  OpenrE2eLab lab{makeTopology()};
  lab.start();
  folly::ScopedEventBaseThread io;
  auto* evb = io.getEventBase();
  co_await co_withExecutor(evb, scenario(*evb, lab.controlPort()));
}

CO_TEST(KvStoreStreamLimitsE2ETest, FirstCreditFreesSnapshotSlot) {
  co_await run(checkSnapshotGate);
}

CO_TEST(KvStoreStreamLimitsE2ETest, CancelFreesSubscriberSlot) {
  co_await run(checkSubscriberCap);
}

CO_TEST(KvStoreStreamLimitsE2ETest, QueueOverflowRequiresFreshSubscription) {
  co_await run(checkQueueRollover);
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
