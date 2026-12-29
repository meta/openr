/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/coro/Task.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
constexpr auto kTimeout = 20s;
constexpr auto kFibClient = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "retaining-peer";
constexpr char kArea[] = "0";
constexpr char kDutIf[] = "e2e-dut-1";
constexpr char kPeerIf[] = "e2e-peer-1";
constexpr char kDutV6[] = "fe80::101";
constexpr char kPeerV6[] = "fe80::201";
constexpr char kRemoved[] = "2001:db8:d1::/64";
constexpr char kRetained[] = "2001:db8:d2::/64";
constexpr char kLive[] = "2001:db8:d3::/64";
constexpr char kRemovedTag[] = "old-removed-config";
constexpr char kOldRetainedTag[] = "old-retained-config";
constexpr char kNewRetainedTag[] = "new-retained-config";

std::string
ownedKey(const char* prefix) {
  return PrefixKey(kDut, folly::IPAddress::createNetwork(prefix), kArea)
      .getPrefixKeyV2();
}

thrift::KeyVals
reciprocalPeerAdjacency() {
  /* The first addPeer() link has the interface names and addresses above. */
  const auto adjacency = createThriftAdjacency(
      kDut,
      kPeerIf,
      kDutV6,
      "0.0.0.0",
      /*metric=*/1,
      /*adjLabel=*/10103,
      /*isOverloaded=*/false,
      /*rtt=*/0,
      /*timestamp=*/0,
      /*weight=*/1,
      kDutIf);
  const auto database = createAdjDb(
      kPeer, {adjacency}, /*nodeLabel=*/50103, /*overLoadBit=*/false, kArea);
  apache::thrift::CompactSerializer serializer;
  return {{
      std::string{"adj:"} + kPeer,
      createThriftValue(1, kPeer, writeThriftObjStr(database, serializer)),
  }};
}

thrift::OriginatedPrefix
configured(const char* prefix, const char* tag) {
  thrift::OriginatedPrefix route;
  route.prefix() = prefix;
  route.tags() = {tag};
  route.minimum_supporting_routes() = 0;
  route.install_to_fib() = false;
  return route;
}

OpenrE2eLab::ConfigCustomizer
startupConfig(bool includeRemoved) {
  return [includeRemoved](thrift::OpenrConfig& config) {
    auto prefixes = std::vector{configured(
        kRetained, includeRemoved ? kOldRetainedTag : kNewRetainedTag)};
    if (includeRemoved) {
      prefixes.push_back(configured(kRemoved, kRemovedTag));
    }
    config.originated_prefixes() = std::move(prefixes);
  };
}

std::optional<thrift::Value>
findValue(const thrift::KeyVals& keys, const std::string& key) {
  const auto found = keys.find(key);
  return found == keys.end() ? std::nullopt
                             : std::optional<thrift::Value>{found->second};
}

void
expectSameValue(const thrift::Value& before, const thrift::Value& actual) {
  EXPECT_EQ(*before.originatorId(), *actual.originatorId());
  EXPECT_EQ(*before.version(), *actual.version());
  EXPECT_EQ(before.value().to_optional(), actual.value().to_optional());
}

struct ReturningDump {
  bool requestedWithoutOldKeys;
  std::optional<thrift::Value> removed;
  std::optional<thrift::Value> retained;
};

class RetainingPeer final : public FakeKvStoreHandler {
 public:
  RetainingPeer()
      : FakeKvStoreHandler{kPeer, reciprocalPeerAdjacency(), kArea} {}

  void
  watchRestartDump() {
    const std::lock_guard lock{mutex_};
    watchRestart_ = true;
  }

  std::optional<ReturningDump>
  returningDump() {
    const std::lock_guard lock{mutex_};
    return returningDump_;
  }

  folly::coro::movable_task<std::unique_ptr<thrift::Publication>>
  co_getKvStoreKeyValsFilteredArea(
      std::unique_ptr<thrift::KeyDumpParams> filter,
      std::unique_ptr<std::string> area) override {
    const bool isDutSync = *area == kArea &&
        filter->senderId().value_or("") == kDut &&
        filter->keyValHashes().has_value();
    const bool requestedWithoutOldKeys = isDutSync &&
        !filter->keyValHashes()->contains(removedKey_) &&
        !filter->keyValHashes()->contains(retainedKey_);
    auto result = makeFilteredPublication(*filter, *area);
    if (isDutSync) {
      const std::lock_guard lock{mutex_};
      if (watchRestart_ && !returningDump_) {
        returningDump_ = ReturningDump{
            requestedWithoutOldKeys,
            findValue(*result->keyVals(), removedKey_),
            findValue(*result->keyVals(), retainedKey_)};
      }
    }
    co_return result;
  }

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    mergeReceivedKeyValues(*params, *area);
    const std::lock_guard lock{mutex_};
    changed_.notify_all();
    co_return;
  }

  std::optional<thrift::Value>
  awaitNewer(const char* prefix, std::int64_t previous) {
    std::unique_lock lock{mutex_};
    std::optional<thrift::Value> value;
    if (!changed_.wait_for(lock, kTimeout, [&] {
          value = findValue(getKvStore(), ownedKey(prefix));
          return value && *value->version() > previous;
        })) {
      return std::nullopt;
    }
    return value;
  }

 private:
  const std::string removedKey_{ownedKey(kRemoved)};
  const std::string retainedKey_{ownedKey(kRetained)};
  std::mutex mutex_;
  std::condition_variable changed_;
  bool watchRestart_{false};
  std::optional<ReturningDump> returningDump_;
};

void
expectConfig(
    const thrift::Value& value, const char* prefix, const char* tag = nullptr) {
  EXPECT_EQ(kDut, *value.originatorId());
  ASSERT_TRUE(value.value().has_value());
  const auto db =
      apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
          *value.value());
  EXPECT_EQ(kDut, *db.thisNodeName());
  EXPECT_EQ(tag == nullptr, *db.deletePrefix());
  thrift::PrefixEntry expected;
  expected.prefix() = toIpPrefix(prefix);
  if (tag) {
    expected.type() = thrift::PrefixType::CONFIG;
    expected.tags() = {tag};
  }
  EXPECT_EQ(std::vector{expected}, *db.prefixEntries());
}

TEST(SelfOriginRestartE2ETest, RemovesStaleConfigReturnedByStartupFullSync) {
  auto peer = std::make_shared<RetainingPeer>();
  std::optional<thrift::Value> oldRemoved;
  std::optional<thrift::Value> oldRetained;
  {
    OpenrE2eLab first{kDut, startupConfig(/*includeRemoved=*/true)};
    first.addPeer(kPeer, peer);
    first.start();
    ASSERT_TRUE(first.awaitAdjacency(kPeer, /*isUp=*/true, kTimeout));
    oldRemoved = peer->awaitNewer(kRemoved, 0);
    oldRetained = peer->awaitNewer(kRetained, 0);
    ASSERT_TRUE(oldRemoved && oldRetained);
    ASSERT_NO_FATAL_FAILURE(expectConfig(*oldRemoved, kRemoved, kRemovedTag));
    ASSERT_NO_FATAL_FAILURE(
        expectConfig(*oldRetained, kRetained, kOldRetainedTag));
    first.stop();
  }

  const auto stoppedStore = peer->getKvStore();
  ASSERT_TRUE(stoppedStore.contains(ownedKey(kRemoved)));
  ASSERT_TRUE(stoppedStore.contains(ownedKey(kRetained)));
  expectSameValue(*oldRemoved, stoppedStore.at(ownedKey(kRemoved)));
  expectSameValue(*oldRetained, stoppedStore.at(ownedKey(kRetained)));

  peer->watchRestartDump();
  OpenrE2eLab second{kDut, startupConfig(/*includeRemoved=*/false)};
  second.addPeer(kPeer, peer);
  second.start();
  ASSERT_TRUE(second.awaitAdjacency(kPeer, /*isUp=*/true, kTimeout));
  const auto deleted = peer->awaitNewer(kRemoved, *oldRemoved->version());
  const auto replaced = peer->awaitNewer(kRetained, *oldRetained->version());
  ASSERT_TRUE(deleted && replaced);
  const auto dump = peer->returningDump();
  ASSERT_TRUE(dump && dump->removed && dump->retained);
  EXPECT_TRUE(dump->requestedWithoutOldKeys);
  expectSameValue(*oldRemoved, *dump->removed);
  expectSameValue(*oldRetained, *dump->retained);
  ASSERT_NO_FATAL_FAILURE(expectConfig(*deleted, kRemoved));
  ASSERT_NO_FATAL_FAILURE(expectConfig(*replaced, kRetained, kNewRetainedTag));

  second.startFibServiceObservation();
  second.advertisePrefix(kPeer, kLive);
  const auto marker = second.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(marker);
  EXPECT_EQ(kFibClient, marker->clientId);
  EXPECT_EQ("addUnicastRoutes", marker->method);
  EXPECT_TRUE(marker->accepted);
  EXPECT_EQ(std::vector<std::string>{kLive}, marker->acceptedPrefixes);
  ASSERT_EQ(1, marker->routes.size());
  EXPECT_EQ(toIpPrefix(kLive), *marker->routes.front().dest());
  ASSERT_EQ(1, marker->routes.front().nextHops()->size());
  const auto& hop = marker->routes.front().nextHops()->front();
  EXPECT_EQ(kDutIf, hop.address()->ifName().value_or(""));
  EXPECT_EQ(folly::IPAddress{kPeerV6}, toIPAddress(*hop.address()));
  EXPECT_TRUE(second.awaitProgrammedRoute(kLive, {kPeer}, 0ms));

  const auto finalStore = peer->getKvStore();
  ASSERT_TRUE(finalStore.contains(ownedKey(kRemoved)));
  ASSERT_TRUE(finalStore.contains(ownedKey(kRetained)));
  expectSameValue(*deleted, finalStore.at(ownedKey(kRemoved)));
  expectSameValue(*replaced, finalStore.at(ownedKey(kRetained)));
}

} // namespace
} // namespace openr::e2e
