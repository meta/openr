/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <array>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/async/RpcOptions.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using KvClient = apache::thrift::Client<thrift::KvStoreService>;
using Type = thrift::PrefixType;

constexpr auto kTimeout = 15s;
constexpr auto kRpcTimeout = 5000ms;
constexpr char kDut[] = "dut";
constexpr char kControl[] = "2001:db8:7400::/64";

struct PeerScope {
  const char* name;
  const char* area;
};
constexpr std::array kPeers{PeerScope{"east", "E"}, PeerScope{"west", "W"}};
using Versions = std::array<int64_t, kPeers.size()>;

Topology
makeTopology() {
  NodeOptions dut;
  dut.areas = {kPeers[0].area, kPeers[1].area};
  TopologyBuilder topology{"prefix-type-sync"};
  topology.realNode(kDut, dut);
  for (const auto& peer : kPeers) {
    NodeOptions options;
    options.areas = {peer.area};
    LinkOptions link;
    link.area = peer.area;
    topology.syntheticNode(peer.name, options).link(kDut, peer.name, link);
  }
  return topology.build();
}

thrift::PrefixEntry
route(const char* cidr, Type type, int32_t preference, const char* tag) {
  thrift::PrefixEntry entry;
  entry.prefix() = toIpPrefix(folly::IPAddress::createNetwork(cidr));
  entry.type() = type;
  entry.metrics()->path_preference() = preference;
  entry.tags() = {tag};
  return entry;
}

thrift::PrefixDatabase
expectedPublication(const thrift::PrefixEntry& entry, bool withdrawn) {
  thrift::PrefixDatabase db;
  db.thisNodeName() = kDut;
  db.deletePrefix() = withdrawn;
  if (withdrawn) {
    thrift::PrefixEntry tombstone;
    tombstone.prefix() = *entry.prefix();
    db.prefixEntries() = {std::move(tombstone)};
  } else {
    db.prefixEntries() = {entry};
  }
  return db;
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& eventBase, uint16_t port) {
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(
          &eventBase, "::1", port, kRpcTimeout.count()));
  channel->setTimeout(kRpcTimeout.count());
  return channel;
}

class PeerObserver final {
 public:
  PeerObserver(
      PeerScope scope, apache::thrift::RocketClientChannel::Ptr channel)
      : scope_{scope}, client_{std::move(channel)} {}

  int64_t
  expectUpdate(
      const thrift::PrefixEntry& entry,
      const thrift::PrefixDatabase& expected,
      int64_t previous) {
    const auto key = prefixKey(entry);
    SCOPED_TRACE(testing::Message() << scope_.name << " " << key);
    const auto deadline = Clock::now() + kTimeout;
    while (Clock::now() < deadline) {
      const auto remaining =
          std::chrono::ceil<std::chrono::milliseconds>(deadline - Clock::now());
      if (auto value = read(key, std::clamp(remaining, 1ms, kRpcTimeout));
          value && *value->version() > previous) {
        expectPayload(*value, expected);
        return *value->version();
      }
    }
    throw std::runtime_error(
        std::string{scope_.name} + " did not receive a newer " + key +
        " after version " + std::to_string(previous));
  }

  void
  expectUnchanged(const thrift::PrefixEntry& entry, int64_t version) {
    const auto key = prefixKey(entry);
    SCOPED_TRACE(testing::Message() << scope_.name << " " << key);
    const auto value = read(key, kRpcTimeout);
    ASSERT_TRUE(value);
    EXPECT_EQ(version, *value->version());
    expectPayload(*value, expectedPublication(entry, /*withdrawn=*/false));
  }

  void
  expectMissing(const thrift::PrefixEntry& entry) {
    const auto key = prefixKey(entry);
    SCOPED_TRACE(testing::Message() << scope_.name << " " << key);
    EXPECT_FALSE(read(key, kRpcTimeout).has_value());
  }

 private:
  std::string
  prefixKey(const thrift::PrefixEntry& entry) const {
    return PrefixKey(kDut, toIPNetwork(*entry.prefix()), scope_.area)
        .getPrefixKeyV2();
  }

  std::optional<thrift::Value>
  read(const std::string& key, std::chrono::milliseconds timeout) {
    apache::thrift::RpcOptions options;
    options.setTimeout(timeout);
    thrift::Publication publication;
    client_.sync_getKvStoreKeyValsArea(
        options, publication, {key}, scope_.area);
    EXPECT_EQ(scope_.area, *publication.area());
    const auto it = publication.keyVals()->find(key);
    if (it == publication.keyVals()->end()) {
      return std::nullopt;
    }
    return it->second;
  }

  static void
  expectPayload(
      const thrift::Value& value, const thrift::PrefixDatabase& expected) {
    EXPECT_EQ(kDut, *value.originatorId());
    ASSERT_TRUE(value.value().has_value());
    const auto actual =
        apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
            *value.value());
    EXPECT_EQ(expected, actual);
  }

  PeerScope scope_;
  KvClient client_;
};

class PrefixTypeSyncE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    ctrl_ =
        std::make_unique<CtrlClient>(connect(eventBase_, lab_.controlPort()));
    ctrl().sync_advertisePrefixes({control_});
    for (size_t i = 0; i < kPeers.size(); ++i) {
      const auto& peer = kPeers[i];
      SCOPED_TRACE(peer.name);
      ASSERT_TRUE(lab_.awaitPeerPrefix(
          peer.name, kControl, /*isAdvertised=*/true, kTimeout));
      thrift::PeersMap peers;
      ctrl().sync_getKvStorePeersArea(peers, peer.area);
      ASSERT_TRUE(peers.contains(peer.name));
      const auto port = *peers.at(peer.name).ctrlPort();
      ASSERT_GT(port, 0);
      ASSERT_LE(port, std::numeric_limits<uint16_t>::max());
      observers_[i] = std::make_unique<PeerObserver>(
          peer, connect(eventBase_, static_cast<uint16_t>(port)));
    }
    controlVersions_ = expectAdvertised(control_);
  }

  Versions
  expectAdvertised(const thrift::PrefixEntry& entry, Versions previous = {}) {
    return expectUpdate(entry, previous, /*withdrawn=*/false);
  }

  void
  expectWithdrawn(const thrift::PrefixEntry& entry, Versions previous) {
    expectUpdate(entry, previous, /*withdrawn=*/true);
  }

  void
  expectUnchanged(const thrift::PrefixEntry& entry, Versions previous) {
    for (size_t i = 0; i < observers_.size(); ++i) {
      observers_[i]->expectUnchanged(entry, previous[i]);
    }
  }

  void
  expectMissing(const thrift::PrefixEntry& entry) {
    for (const auto& observer : observers_) {
      observer->expectMissing(entry);
    }
  }

  void
  expectControlUnchanged() {
    expectUnchanged(control_, controlVersions_);
  }

  CtrlClient&
  ctrl() {
    return *ctrl_;
  }

 private:
  Versions
  expectUpdate(
      const thrift::PrefixEntry& entry, Versions previous, bool withdrawn) {
    const auto expected = expectedPublication(entry, withdrawn);
    Versions versions;
    for (size_t i = 0; i < observers_.size(); ++i) {
      versions[i] = observers_[i]->expectUpdate(entry, expected, previous[i]);
    }
    return versions;
  }

  OpenrE2eLab lab_{makeTopology()};
  folly::EventBase eventBase_;
  std::unique_ptr<CtrlClient> ctrl_;
  std::array<std::unique_ptr<PeerObserver>, kPeers.size()> observers_;
  const thrift::PrefixEntry control_{
      route(kControl, Type::DEFAULT, 10, "control")};
  Versions controlVersions_{};
};

TEST_F(PrefixTypeSyncE2ETest, WithdrawWinningTypeReadvertisesTheOtherType) {
  constexpr char kShared[] = "2001:db8:7410::/64";
  const auto fallback = route(kShared, Type::BREEZE, 20, "breeze-fallback");
  const auto winner = route(kShared, Type::VIP, 70, "vip-winner");
  expectMissing(fallback);

  ctrl().sync_advertisePrefixes({fallback});
  const auto initial = expectAdvertised(fallback);

  ctrl().sync_advertisePrefixes({winner});
  const auto winning = expectAdvertised(winner, initial);
  expectControlUnchanged();

  ctrl().sync_withdrawPrefixesByType(Type::VIP);
  const auto restored = expectAdvertised(fallback, winning);
  expectControlUnchanged();

  ctrl().sync_withdrawPrefixesByType(Type::BREEZE);
  expectWithdrawn(fallback, restored);
  expectControlUnchanged();
}

TEST_F(PrefixTypeSyncE2ETest, SyncReplacesOnlyTheSpecifiedType) {
  const auto oldA = route("2001:db8:7420::/64", Type::BREEZE, 20, "old-a");
  const auto oldB = route("2001:db8:7421::/64", Type::BREEZE, 20, "old-b");
  const auto common = route("2001:db8:7422::/64", Type::BREEZE, 30, "keep");
  const auto added = route("2001:db8:7423::/64", Type::BREEZE, 40, "add");
  const auto other = route("2001:db8:7424::/64", Type::VIP, 50, "other-type");

  ctrl().sync_advertisePrefixes({other});
  const auto otherVersions = expectAdvertised(other);
  ctrl().sync_syncPrefixesByType(Type::BREEZE, {oldA, oldB, common});
  const auto oldAVersions = expectAdvertised(oldA);
  const auto oldBVersions = expectAdvertised(oldB);
  const auto commonVersions = expectAdvertised(common);
  expectMissing(added);

  ctrl().sync_syncPrefixesByType(Type::BREEZE, {common, added});
  expectWithdrawn(oldA, oldAVersions);
  expectWithdrawn(oldB, oldBVersions);
  const auto addedVersions = expectAdvertised(added);
  expectUnchanged(common, commonVersions);
  expectUnchanged(other, otherVersions);
  expectControlUnchanged();

  ctrl().sync_syncPrefixesByType(Type::BREEZE, {});
  expectWithdrawn(common, commonVersions);
  expectWithdrawn(added, addedVersions);
  expectUnchanged(other, otherVersions);
  expectControlUnchanged();
}

} // namespace
} // namespace openr::e2e
