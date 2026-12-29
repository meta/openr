/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <initializer_list>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include <folly/coro/Task.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/testing/TestUtil.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/scale/FakeKvStoreHandler.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Ctrl = apache::thrift::Client<thrift::OpenrCtrl>;
constexpr auto kTimeout = 20s;
constexpr char kDut[] = "dut";
constexpr char kArea[] = "0";
constexpr char kAdjKey[] = "adj:dut";
constexpr char kTarget[] = "2001:db8:68:1::/64";
constexpr char kControl[] = "2001:db8:68:2::/64";
constexpr int32_t kSoftIncrement = 100;
constexpr int32_t kBackupCap = 20;

struct Peer {
  const char* name;
  const char* dutIf;
  const char* peerIf;
  const char* dutV6;
  const char* peerV6;
};

constexpr Peer kPrimary{
    "primary", "e2e-dut-1", "e2e-peer-1", "fe80::101", "fe80::201"};
constexpr Peer kBackup{
    "backup", "e2e-dut-2", "e2e-peer-2", "fe80::102", "fe80::202"};

thrift::KeyVals
peerKeys(const Peer& peer, std::initializer_list<const char*> prefixes) {
  const auto adjacency = createThriftAdjacency(
      kDut,
      peer.peerIf,
      peer.dutV6,
      "0.0.0.0",
      /*metric=*/1,
      /*adjLabel=*/0,
      /*isOverloaded=*/false,
      /*rtt=*/0,
      /*timestamp=*/0,
      /*weight=*/1,
      peer.dutIf);
  apache::thrift::CompactSerializer serializer;
  thrift::KeyVals keys;
  keys.emplace(
      std::string{"adj:"} + peer.name,
      createThriftValue(
          /*version=*/1,
          peer.name,
          writeThriftObjStr(
              createAdjDb(
                  peer.name, {adjacency}, 0, /*overLoadBit=*/false, kArea),
              serializer)));
  for (const auto* prefix : prefixes) {
    keys.insert(createPrefixKeyValue(peer.name, 1, toIpPrefix(prefix), kArea));
  }
  return keys;
}

class AdjacencyObserver final : public FakeKvStoreHandler {
 public:
  AdjacencyObserver()
      : FakeKvStoreHandler(
            kPrimary.name, peerKeys(kPrimary, {kTarget, kControl}), kArea) {}

  folly::coro::movable_task<void>
  co_setKvStoreKeyVals(
      std::unique_ptr<thrift::KeySetParams> params,
      std::unique_ptr<std::string> area) override {
    const auto found = params->keyVals()->find(kAdjKey);
    if (*area == kArea && params->senderId().value_or("") == kDut &&
        found != params->keyVals()->end() && found->second.value()) {
      apache::thrift::CompactSerializer serializer;
      const auto db = readThriftObjStr<thrift::AdjacencyDatabase>(
          *found->second.value(), serializer);
      {
        std::lock_guard lock{mutex_};
        if (!first_) {
          first_ = db;
        }
        if (!firstComplete_ && db.adjacencies()->size() == 2) {
          firstComplete_ = db;
        }
      }
      received_.notify_all();
    }
    mergeReceivedKeyValues(*params, *area);
    co_return;
  }

  void
  expectFirst(
      bool overloaded, int32_t increment, int32_t primary, int32_t backup) {
    std::unique_lock lock{mutex_};
    ASSERT_TRUE(received_.wait_for(lock, kTimeout, [&] {
      return firstComplete_.has_value();
    })) << "Primary peer did not receive adj:dut with both links";
    for (const auto* db : {&*first_, &*firstComplete_}) {
      EXPECT_EQ(kDut, *db->thisNodeName());
      EXPECT_EQ(kArea, *db->area());
      EXPECT_EQ(overloaded, *db->isOverloaded());
      EXPECT_EQ(increment, *db->nodeMetricIncrementVal());
    }
    for (const auto& [peer, metric] :
         {std::pair{kPrimary, primary}, std::pair{kBackup, backup}}) {
      SCOPED_TRACE(peer.name);
      const auto& adjacencies = *firstComplete_->adjacencies();
      const auto found =
          std::ranges::find_if(adjacencies, [&](const auto& adj) {
            return *adj.otherNodeName() == peer.name;
          });
      ASSERT_NE(adjacencies.end(), found);
      EXPECT_EQ(peer.dutIf, *found->ifName());
      EXPECT_EQ(metric, *found->metric());
      EXPECT_EQ(0, *found->linkMetricIncrementVal());
      EXPECT_FALSE(*found->isOverloaded());
    }
  }

 private:
  std::mutex mutex_;
  std::condition_variable received_;
  std::optional<thrift::AdjacencyDatabase> first_;
  std::optional<thrift::AdjacencyDatabase> firstComplete_;
};

void
expectNextHop(
    const OpenrE2eLab::FibServiceCall& call,
    const char* prefix,
    const Peer& peer) {
  SCOPED_TRACE(prefix);
  const auto dest = toIpPrefix(prefix);
  const auto route = std::ranges::find_if(
      call.routes, [&](const auto& r) { return *r.dest() == dest; });
  ASSERT_NE(call.routes.end(), route);
  ASSERT_EQ(1, route->nextHops()->size());
  const auto& address = *route->nextHops()->front().address();
  EXPECT_EQ(peer.dutIf, address.ifName().value_or(""));
  EXPECT_EQ(peer.peerV6, toIPAddress(address).str());
}

struct Startup {
  std::string stateFile;
  std::optional<std::string> flagFile;
  bool soft;
  bool assumeDrained{false};
  bool saveUndrained{false};
};

enum class Drain { Undrained, Soft, Hard };

void
expectStartup(const Startup& startup, Drain expected) {
  auto primary = std::make_shared<AdjacencyObserver>();
  OpenrE2eLab lab{kDut, [&](thrift::OpenrConfig& config) {
                    config.persistent_config_store_path() = startup.stateFile;
                    if (startup.flagFile) {
                      config.undrained_flag_path() = *startup.flagFile;
                    }
                    config.enable_rib_policy() = false;
                    config.enable_soft_drain() = startup.soft;
                    config.assume_drained() = startup.assumeDrained;
                    config.softdrained_node_increment() = kSoftIncrement;
                    thrift::InterfaceMetricStatic backup;
                    backup.interface_regexes() = {kBackup.dutIf};
                    backup.metric() = 5;
                    backup.max_metric() = kBackupCap;
                    config.link_monitor_config()->static_interface_metrics() = {
                        std::move(backup)};
                  }};
  lab.addPeer(kPrimary.name, primary);
  lab.addPeer(
      kBackup.name,
      std::make_shared<FakeKvStoreHandler>(
          kBackup.name, peerKeys(kBackup, {kTarget}), kArea));
  lab.startFibServiceObservation();
  lab.start();

  const auto call = lab.awaitFibServiceCall(kTimeout);
  ASSERT_TRUE(call) << "FibService did not receive its initial write";
  EXPECT_EQ("syncFib", call->method);
  EXPECT_EQ(static_cast<int16_t>(thrift::FibClient::OPENR), call->clientId);
  ASSERT_TRUE(call->accepted);
  const bool soft = expected == Drain::Soft;
  const auto& best = soft ? kBackup : kPrimary;
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*call, kTarget, best));
  ASSERT_NO_FATAL_FAILURE(expectNextHop(*call, kControl, kPrimary));
  ASSERT_NO_FATAL_FAILURE(primary->expectFirst(
      expected == Drain::Hard,
      soft ? kSoftIncrement : 0,
      soft ? 101 : 1,
      soft ? kBackupCap : 5));

  if (startup.saveUndrained) {
    folly::EventBase evb;
    constexpr int kRpcTimeoutMs = 5000;
    auto channel = apache::thrift::RocketClientChannel::newChannel(
        folly::AsyncSocket::newSocket(
            &evb, "::1", lab.controlPort(), kRpcTimeoutMs));
    channel->setTimeout(kRpcTimeoutMs);
    Ctrl ctrl{std::move(channel)};
    ctrl.sync_setNodeOverload();
    ctrl.sync_unsetNodeOverload();
  }
}

class DrainFlagRestartE2ETest : public testing::TestWithParam<bool> {};

TEST_P(
    DrainFlagRestartE2ETest, OverridesSavedUndrainedStateOnFirstPublication) {
  folly::test::TemporaryDirectory temp;
  const auto store = (temp.path() / "store").string();
  const auto flag = (temp.path() / "undrained").string();
  auto createFlag = [&] {
    std::ofstream file{flag};
    file.close();
    ASSERT_TRUE(file);
  };
  const bool soft = GetParam();
  ASSERT_NO_FATAL_FAILURE(createFlag());
  ASSERT_NO_FATAL_FAILURE(expectStartup(
      {store, flag, soft, /*assumeDrained=*/false, /*saveUndrained=*/true},
      Drain::Undrained));
  // Confirm that the saved state is read back before testing the flag override.
  ASSERT_NO_FATAL_FAILURE(expectStartup(
      {store, std::nullopt, soft, /*assumeDrained=*/true}, Drain::Undrained));
  ASSERT_TRUE(std::filesystem::remove(flag));
  {
    SCOPED_TRACE("Restart with the flag absent");
    ASSERT_NO_FATAL_FAILURE(
        expectStartup({store, flag, soft}, soft ? Drain::Soft : Drain::Hard));
  }
  ASSERT_NO_FATAL_FAILURE(createFlag());
  SCOPED_TRACE("Restart with the flag restored");
  ASSERT_NO_FATAL_FAILURE(expectStartup({store, flag, soft}, Drain::Undrained));
}

INSTANTIATE_TEST_SUITE_P(
    DrainModes,
    DrainFlagRestartE2ETest,
    testing::Bool(),
    [](const testing::TestParamInfo<bool>& info) {
      return info.param ? "Soft" : "Hard";
    });

TEST(DrainFlagFreshStoreE2ETest, AbsentFlagOverridesAssumeUndrained) {
  folly::test::TemporaryDirectory temp;
  EXPECT_NO_FATAL_FAILURE(expectStartup(
      {(temp.path() / "store").string(),
       (temp.path() / "undrained").string(),
       /*soft=*/true},
      Drain::Soft));
}

} // namespace
} // namespace openr::e2e
