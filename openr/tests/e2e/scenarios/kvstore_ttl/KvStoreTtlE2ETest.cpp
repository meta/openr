/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/Constants.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using Reason = thrift::KvStoreNoMergeReason;
using namespace std::chrono_literals;

constexpr char kDut[] = "dut";
constexpr char kPeer[] = "spine";
constexpr char kArea[] = "0";
constexpr char kBaseline[] = "2001:db8:60::/64";
constexpr auto kConvergence = 20s;
constexpr auto kInitialTtl = 7000ms;
constexpr auto kRefreshedTtl = 15000ms;
constexpr int kRpcTimeoutMs{2000};

Topology
makeTopology(std::int32_t& port) {
  NodeOptions node;
  node.customizeConfig = [&port](thrift::OpenrConfig& config) {
    port = config.thrift_server()->kvstore_peer_port().value();
  };
  return TopologyBuilder{"kvstore-ttl"}
      .router(kDut, node)
      .peer(kPeer)
      .link(kDut, kPeer)
      .build();
}

struct PrefixAdvertisement {
  std::string key;
  thrift::Value value;
};

PrefixAdvertisement
prefixAdvertisement(const std::string& cidr, std::int64_t ttlMs) {
  apache::thrift::CompactSerializer serializer;
  const auto entry =
      createPrefixEntry(toIpPrefix(folly::IPAddress::createNetwork(cidr)));
  const auto [key, db] = createPrefixKeyAndDb(kPeer, entry, kArea);
  return {
      key.getPrefixKeyV2(),
      createThriftValue(
          /*version=*/1, kPeer, writeThriftObjStr(db, serializer), ttlMs)};
}

thrift::Value
refreshValue(
    const PrefixAdvertisement& prefix,
    std::chrono::milliseconds ttl,
    std::int64_t ttlVersion) {
  thrift::Value refresh;
  refresh.version() = *prefix.value.version();
  refresh.originatorId() = *prefix.value.originatorId();
  refresh.ttl() = ttl.count();
  refresh.ttlVersion() = ttlVersion;
  return refresh;
}

class KvStoreTtlE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    ASSERT_GT(port_, 0);
    ASSERT_TRUE(lab_.awaitAdjacency(kPeer, /*isUp=*/true, kConvergence));
    lab_.advertisePrefix(kPeer, kBaseline);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kBaseline, {kPeer}, kConvergence));

    auto socket = folly::AsyncSocket::newSocket(
        &evb_, "::1", static_cast<std::uint16_t>(port_), kRpcTimeoutMs);
    auto channel =
        apache::thrift::RocketClientChannel::newChannel(std::move(socket));
    channel->setTimeout(kRpcTimeoutMs);
    client_ = std::make_unique<KvClient>(std::move(channel));
  }

  thrift::SetKeyValsResult
  publish(thrift::KeyVals keys) {
    thrift::KeySetParams params;
    params.keyVals() = std::move(keys);
    params.nodeIds() = {kPeer};
    params.senderId() = kPeer;
    thrift::SetKeyValsResult result;
    client_->sync_setKvStoreKeyValues(result, params, kArea);
    return result;
  }

  std::optional<thrift::Value>
  readKey(const std::string& key) {
    thrift::Publication reply;
    client_->sync_getKvStoreKeyValsArea(reply, {key}, kArea);
    EXPECT_EQ(kArea, *reply.area());
    const auto it = reply.keyVals()->find(key);
    if (it == reply.keyVals()->end()) {
      return std::nullopt;
    }
    return it->second;
  }

  void
  expectStored(
      const PrefixAdvertisement& advertisement,
      std::int64_t expectedTtlVersion,
      std::int64_t upperTtlMs) {
    const auto actual = readKey(advertisement.key);
    ASSERT_TRUE(actual) << advertisement.key;
    EXPECT_EQ(
        advertisement.value.value().to_optional(),
        actual->value().to_optional());
    EXPECT_EQ(*advertisement.value.version(), *actual->version());
    EXPECT_EQ(*advertisement.value.originatorId(), *actual->originatorId());
    EXPECT_EQ(
        advertisement.value.hash().to_optional(), actual->hash().to_optional());
    EXPECT_EQ(expectedTtlVersion, *actual->ttlVersion());
    if (upperTtlMs == Constants::kTtlInfinity) {
      EXPECT_EQ(Constants::kTtlInfinity, *actual->ttl());
    } else {
      EXPECT_GT(*actual->ttl(), 0);
      EXPECT_LE(*actual->ttl(), upperTtlMs);
    }
  }

  std::int32_t port_{0};
  OpenrE2eLab lab_{makeTopology(port_)};
  folly::EventBase evb_;
  std::unique_ptr<KvClient> client_;
};

TEST_F(KvStoreTtlE2ETest, ExpiryRemovesOnlyTheFiniteRoute) {
  constexpr char kFinite[] = "2001:db8:61::/64";
  constexpr char kPermanent[] = "2001:db8:62::/64";
  const auto finite = prefixAdvertisement(kFinite, kInitialTtl.count());
  const auto permanent =
      prefixAdvertisement(kPermanent, Constants::kTtlInfinity);
  ASSERT_FALSE(readKey(finite.key));
  ASSERT_FALSE(readKey(permanent.key));

  const auto result =
      publish({{finite.key, finite.value}, {permanent.key, permanent.value}});
  ASSERT_TRUE(result.noMergeReasons()->empty());
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kFinite, {kPeer}, kConvergence));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kPermanent, {kPeer}, kConvergence));
  expectStored(finite, /*expectedTtlVersion=*/0, kInitialTtl.count());
  expectStored(permanent, /*expectedTtlVersion=*/0, Constants::kTtlInfinity);

  ASSERT_TRUE(lab_.awaitRouteAbsent(kFinite, kConvergence));
  EXPECT_FALSE(readKey(finite.key));
  expectStored(permanent, /*expectedTtlVersion=*/0, Constants::kTtlInfinity);
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kPermanent, {kPeer}, 0ms));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kBaseline, {kPeer}, 0ms));
  EXPECT_TRUE(lab_.awaitAdjacency(kPeer, /*isUp=*/true, 500ms));
}

TEST_F(KvStoreTtlE2ETest, RefreshPreservesPayloadAndExtendsRouteLifetime) {
  constexpr char kRefreshed[] = "2001:db8:63::/64";
  constexpr char kUnrefreshed[] = "2001:db8:64::/64";
  const auto refreshed = prefixAdvertisement(kRefreshed, kInitialTtl.count());
  const auto unrefreshed =
      prefixAdvertisement(kUnrefreshed, kInitialTtl.count());
  const auto result = publish(
      {{refreshed.key, refreshed.value}, {unrefreshed.key, unrefreshed.value}});
  ASSERT_TRUE(result.noMergeReasons()->empty());
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kRefreshed, {kPeer}, kConvergence));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kUnrefreshed, {kPeer}, kConvergence));

  const auto refresh = refreshValue(refreshed, kRefreshedTtl, /*ttlVersion=*/1);
  const auto accepted = publish({{refreshed.key, refresh}});
  ASSERT_TRUE(accepted.noMergeReasons()->empty());
  const auto extended = readKey(refreshed.key);
  ASSERT_TRUE(extended);
  EXPECT_GT(*extended->ttl(), kInitialTtl.count());
  expectStored(refreshed, /*expectedTtlVersion=*/1, kRefreshedTtl.count());

  const auto stale = refreshValue(refreshed, kInitialTtl, /*ttlVersion=*/0);
  const auto rejected = publish({{refreshed.key, stale}});
  ASSERT_EQ(1, rejected.noMergeReasons()->count(refreshed.key));
  EXPECT_EQ(
      Reason::NO_NEED_TO_UPDATE, rejected.noMergeReasons()->at(refreshed.key));
  expectStored(refreshed, /*expectedTtlVersion=*/1, kRefreshedTtl.count());

  ASSERT_TRUE(lab_.awaitRouteAbsent(kUnrefreshed, kConvergence));
  EXPECT_FALSE(readKey(unrefreshed.key));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kRefreshed, {kPeer}, 0ms));
  expectStored(refreshed, /*expectedTtlVersion=*/1, kRefreshedTtl.count());

  ASSERT_TRUE(lab_.awaitRouteAbsent(kRefreshed, kConvergence));
  EXPECT_FALSE(readKey(refreshed.key));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kBaseline, {kPeer}, 0ms));
}

TEST_F(KvStoreTtlE2ETest, NewVersionSurvivesPreviousVersionExpiry) {
  constexpr char kReplaced[] = "2001:db8:65::/64";
  constexpr char kUnchanged[] = "2001:db8:66::/64";
  const auto replaced = prefixAdvertisement(kReplaced, kInitialTtl.count());
  const auto unchanged = prefixAdvertisement(kUnchanged, kInitialTtl.count());
  const auto result = publish(
      {{replaced.key, replaced.value}, {unchanged.key, unchanged.value}});
  ASSERT_TRUE(result.noMergeReasons()->empty());
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kReplaced, {kPeer}, kConvergence));
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kUnchanged, {kPeer}, kConvergence));

  auto replacement = replaced;
  replacement.value = createThriftValue(
      /*version=*/2,
      kPeer,
      replaced.value.value().to_optional(),
      Constants::kTtlInfinity);
  const auto accepted = publish({{replacement.key, replacement.value}});
  ASSERT_TRUE(accepted.noMergeReasons()->empty());
  expectStored(replacement, /*expectedTtlVersion=*/0, Constants::kTtlInfinity);

  ASSERT_TRUE(lab_.awaitRouteAbsent(kUnchanged, kConvergence));
  EXPECT_FALSE(readKey(unchanged.key));
  expectStored(replacement, /*expectedTtlVersion=*/0, Constants::kTtlInfinity);
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kReplaced, {kPeer}, 0ms));
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kBaseline, {kPeer}, 0ms));
}

TEST_F(KvStoreTtlE2ETest, NewAdvertisementReinstallsAnExpiredRoute) {
  constexpr char kPrefix[] = "2001:db8:67::/64";
  const auto original = prefixAdvertisement(kPrefix, kInitialTtl.count());
  const auto accepted = publish({{original.key, original.value}});
  ASSERT_TRUE(accepted.noMergeReasons()->empty());
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kPrefix, {kPeer}, kConvergence));
  expectStored(original, /*expectedTtlVersion=*/0, kInitialTtl.count());
  ASSERT_TRUE(lab_.awaitRouteAbsent(kPrefix, kConvergence));
  ASSERT_FALSE(readKey(original.key));

  auto next = original;
  next.value = createThriftValue(
      /*version=*/2,
      kPeer,
      original.value.value().to_optional(),
      Constants::kTtlInfinity);
  const auto reaccepted = publish({{next.key, next.value}});
  ASSERT_TRUE(reaccepted.noMergeReasons()->empty());
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kPrefix, {kPeer}, kConvergence));
  expectStored(next, /*expectedTtlVersion=*/0, Constants::kTtlInfinity);
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kBaseline, {kPeer}, 0ms));
}

} // namespace
} // namespace openr::e2e
