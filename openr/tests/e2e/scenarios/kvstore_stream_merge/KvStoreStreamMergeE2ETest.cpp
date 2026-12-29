/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <cstdint>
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
#include <folly/io/async/ScopedEventBaseThread.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>

#include <openr/common/Constants.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrl_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {
namespace {

using Client = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using Clock = std::chrono::steady_clock;
using Reader = folly::coro::AsyncGenerator<thrift::Publication&&>;
constexpr std::chrono::milliseconds kDeadline{5000};
constexpr char kDut[] = "merge-dut";
constexpr char kOrigin[] = "publisher";
constexpr char kArea[] = "0";
constexpr char kFold[] = "merge:fold";
constexpr char kExpire[] = "merge:expire";
constexpr char kLive[] = "merge:live";
constexpr std::string_view kFiller{"merge:filler:"};

Client
connect(folly::EventBase& eb, std::uint16_t port) {
  auto socket =
      folly::AsyncSocket::newSocket(&eb, "::1", port, kDeadline.count());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kDeadline.count());
  return Client{std::move(channel)};
}

folly::coro::movable_task<Reader>
subscribe(Client& client, int credit) {
  apache::thrift::RpcOptions opts;
  opts.setChunkBufferSize(credit);
  thrift::KeyDumpParams filter;
  filter.keys() = {"^merge:"};
  filter.ignoreTtl() = false;
  const std::set<std::string> areas{kArea};
  auto reply =
      co_await client.co_subscribeAndGetAreaKvStores(opts, filter, areas);
  EXPECT_EQ(1, reply.response.size());
  EXPECT_TRUE(reply.response.at(0).keyVals()->empty());
  co_return std::move(reply.stream).toAsyncGenerator();
}

folly::coro::movable_task<void>
publish(Client& source, std::string key, const thrift::Value& value) {
  thrift::KeySetParams params;
  params.keyVals() = {{std::move(key), value}};
  co_await source.co_setKvStoreKeyVals(params, kArea);
}

folly::coro::movable_task<thrift::Publication>
next(Reader& reader, std::string_view observer, Clock::time_point deadline) {
  const auto left =
      std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
  if (left.count() <= 0) {
    throw std::runtime_error(
        std::string{observer} + " missed publication deadline");
  }
  auto message = co_await folly::coro::timeout(reader.next(), left);
  if (!message) {
    throw std::runtime_error(std::string{observer} + " stream ended");
  }
  EXPECT_EQ(kArea, *message->area()) << observer;
  co_return std::move(*message);
}

folly::coro::movable_task<thrift::Value>
expectUpdate(
    Reader& reader, const std::string& key, std::string_view observer) {
  auto message = co_await next(reader, observer, Clock::now() + kDeadline);
  if (message.keyVals()->size() != 1 || !message.keyVals()->contains(key) ||
      !message.expiredKeys()->empty()) {
    throw std::runtime_error(
        std::string{observer} + " missed update for " + key);
  }
  co_return std::move(message.keyVals()->at(key));
}

folly::coro::movable_task<void>
expectDrain(
    Reader& stalled,
    std::set<std::string> fillers,
    const thrift::Value& expectedFold,
    const thrift::Value& replacement,
    std::string_view fillerPayload) {
  constexpr std::string_view observer{"resumed subscriber"};
  const auto deadline = Clock::now() + kDeadline;
  bool folded{false};
  bool expired{false};
  bool batched{false};
  std::size_t fillerChunks{0};
  while (true) {
    auto message = co_await next(stalled, observer, deadline);
    std::size_t fillerCount{0};
    for (const auto& key : *message.expiredKeys()) {
      CO_ASSERT_EQ(kExpire, key) << observer;
      CO_ASSERT_FALSE(expired) << observer;
      expired = true;
    }
    if (message.keyVals()->contains(kExpire)) {
      EXPECT_EQ(replacement, message.keyVals()->at(kExpire)) << observer;
      EXPECT_TRUE(expired) << observer;
      EXPECT_TRUE(folded) << observer;
      EXPECT_TRUE(fillers.empty()) << observer;
      EXPECT_TRUE(message.expiredKeys()->empty()) << observer;
      break;
    }
    for (const auto& [key, value] : *message.keyVals()) {
      if (key == kFold) {
        CO_ASSERT_FALSE(folded) << observer;
        EXPECT_EQ(expectedFold, value) << observer;
        folded = true;
      } else {
        CO_ASSERT_EQ(1, fillers.erase(key)) << observer << ": " << key;
        CO_ASSERT_TRUE(value.value().has_value()) << observer << ": " << key;
        EXPECT_EQ(fillerPayload, *value.value()) << observer << ": " << key;
        ++fillerCount;
      }
    }
    if (fillerCount != 0) {
      ++fillerChunks;
      batched |= fillerCount > 1;
      EXPECT_LE(
          fillerCount * fillerPayload.size(),
          Constants::kKvStoreStreamMergedPopMaxBytes)
          << observer;
    }
  }
  EXPECT_GT(fillerChunks, 1) << observer;
  EXPECT_TRUE(batched)
      << "separate input publications must share a drain chunk";
}

folly::coro::movable_task<void>
checkMerge(folly::EventBase& eb, std::uint16_t port) {
  auto source = connect(eb, port);
  auto healthyClient = connect(eb, port);
  auto stalledClient = connect(eb, port);
  auto healthy = co_await subscribe(healthyClient, /*credit=*/1);
  auto stalled = co_await subscribe(stalledClient, /*credit=*/0);

  const auto initial = createThriftValue(1, kOrigin, "superseded");
  co_await publish(source, kFold, initial);
  EXPECT_EQ(
      initial, co_await expectUpdate(healthy, kFold, "healthy subscriber"));
  constexpr std::size_t payloadBytes = 500 * 1024;
  constexpr auto count = Constants::kKvStoreStreamMergeBytes / payloadBytes + 2;
  static_assert(count * payloadBytes < Constants::kKvStoreStreamQueueMaxBytes);
  const std::string payload(payloadBytes, 'm');
  const auto filler = createThriftValue(1, kOrigin, payload);
  std::set<std::string> fillers;
  for (std::size_t i = 0; i < count; ++i) {
    const auto key = std::string{kFiller} + std::to_string(i);
    co_await publish(source, key, filler);
    EXPECT_EQ(
        filler, co_await expectUpdate(healthy, key, "healthy subscriber"));
    fillers.insert(key);
  }

  const auto changed = createThriftValue(2, kOrigin, "latest payload", 30000);
  co_await publish(source, kFold, changed);
  const auto observed =
      co_await expectUpdate(healthy, kFold, "healthy subscriber");
  EXPECT_EQ(changed.value().to_optional(), observed.value().to_optional());
  const auto refresh = createThriftValue(2, kOrigin, std::nullopt, 60000, 1);
  co_await publish(source, kFold, refresh);
  const auto refreshed =
      co_await expectUpdate(healthy, kFold, "healthy subscriber");
  EXPECT_FALSE(refreshed.value().has_value());
  EXPECT_EQ(1, *refreshed.ttlVersion());
  EXPECT_GT(*refreshed.ttl(), *observed.ttl());
  EXPECT_LE(*refreshed.ttl(), 60000);
  auto expectedFold = observed;
  expectedFold.ttl() = *refreshed.ttl();
  expectedFold.ttlVersion() = *refreshed.ttlVersion();

  const auto expiring = createThriftValue(1, kOrigin, "short lived", 1000);
  co_await publish(source, kExpire, expiring);
  const auto before =
      co_await expectUpdate(healthy, kExpire, "healthy subscriber");
  EXPECT_EQ(expiring.value().to_optional(), before.value().to_optional());
  const auto expiry =
      co_await next(healthy, "healthy subscriber", Clock::now() + kDeadline);
  EXPECT_EQ(std::vector<std::string>{kExpire}, *expiry.expiredKeys());
  EXPECT_TRUE(expiry.keyVals()->empty());
  const auto replacement = createThriftValue(2, kOrigin, "after expiry");
  co_await publish(source, kExpire, replacement);
  EXPECT_EQ(
      replacement,
      co_await expectUpdate(healthy, kExpire, "healthy subscriber"));
  co_await expectDrain(
      stalled, std::move(fillers), expectedFold, replacement, payload);

  /* Drive two versions before the resumed client grants another credit. */
  for (const int version : {1, 2}) {
    const auto marker =
        createThriftValue(version, kOrigin, "post-drain marker");
    co_await publish(source, kLive, marker);
    EXPECT_EQ(
        marker, co_await expectUpdate(healthy, kLive, "healthy subscriber"));
  }
  for (const int version : {1, 2}) {
    const auto marker =
        createThriftValue(version, kOrigin, "post-drain marker");
    EXPECT_EQ(
        marker, co_await expectUpdate(stalled, kLive, "resumed subscriber"));
  }
}

CO_TEST(KvStoreStreamMergeE2ETest, FoldsAndDrainsBeforeLiveOrderResumes) {
  OpenrE2eLab lab{kDut, [](thrift::OpenrConfig& config) {
                    config.enable_ctrl_thrift_server_limits() = true;
                  }};
  lab.start();
  folly::ScopedEventBaseThread io;
  auto* eb = io.getEventBase();
  co_await co_withExecutor(eb, checkMerge(*eb, lab.controlPort()));
}

} // namespace
} // namespace openr::e2e

int
main(int argc, char** argv) {
  testing::InitGoogleTest(&argc, argv);
  const folly::Init init(&argc, &argv);
  return RUN_ALL_TESTS();
}
