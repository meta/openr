/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

#include <folly/coro/AsyncGenerator.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <folly/io/async/ScopedEventBaseThread.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using CtrlClient = apache::thrift::Client<thrift::OpenrCtrl>;
using StreamClient = apache::thrift::Client<thrift::OpenrCtrlCpp>;

constexpr auto kConvergence = 15s;
constexpr auto kRpcTimeout = 5000ms;
constexpr char kDut[] = "dut";
constexpr char kArea[] = "0";
constexpr char kAdjKey[] = "adj:dut";
constexpr char kAlpha[] = "alpha";
constexpr char kBeta[] = "beta";
constexpr char kGamma[] = "gamma";
constexpr char kAlphaIf[] = "ctrl-alpha";
constexpr char kBetaIf[] = "ctrl-beta";
constexpr char kGammaIf[] = "ctrl-gamma";
constexpr char kMissingIf[] = "ctrl-missing";
constexpr char kPrimary[] = "2001:db8:70::/64";
constexpr char kSecondary[] = "2001:db8:71::/64";
constexpr char kControl[] = "2001:db8:72::/64";
constexpr int32_t kBaseMetric{5};
constexpr int32_t kAlphaCap{15};

LinkOptions
linkTo(const char* interfaceName) {
  LinkOptions link;
  link.first.interfaceName = interfaceName;
  return link;
}

Topology
makeTopology() {
  NodeOptions router;
  router.customizeConfig = [](thrift::OpenrConfig& config) {
    thrift::InterfaceMetricStatic alpha;
    alpha.interface_regexes() = {"^ctrl-alpha$"};
    alpha.metric() = kBaseMetric;
    alpha.max_metric() = kAlphaCap;
    thrift::InterfaceMetricStatic other;
    other.interface_regexes() = {"^ctrl-(beta|gamma)$"};
    other.metric() = kBaseMetric;
    config.link_monitor_config()->static_interface_metrics() = {alpha, other};
  };
  return TopologyBuilder{"link-monitor-controls"}
      .realNode(kDut, router)
      .syntheticNode(kAlpha)
      .syntheticNode(kBeta)
      .syntheticNode(kGamma)
      .link(kDut, kAlpha, linkTo(kAlphaIf))
      .link(kDut, kBeta, linkTo(kBetaIf))
      .link(kDut, kGamma, linkTo(kGammaIf))
      .prefix(kAlpha, kPrimary)
      .prefix(kBeta, kPrimary)
      .prefix(kBeta, kSecondary)
      .prefix(kGamma, kSecondary)
      .prefix(kBeta, kControl)
      .build();
}

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, uint16_t port) {
  const auto timeoutMs = kRpcTimeout.count();
  auto channel = apache::thrift::RocketClientChannel::newChannel(
      folly::AsyncSocket::newSocket(&evb, "::1", port, timeoutMs));
  channel->setTimeout(timeoutMs);
  return channel;
}

class AdjacencyObserver final {
 public:
  ~AdjacencyObserver() {
    thread_.getEventBase()->runInEventBaseThreadAndWait([this] {
      stream_.reset();
      client_.reset();
    });
  }

  thrift::AdjacencyDatabase
  snapshot(uint16_t port) {
    return folly::coro::blockingWait(
        co_withExecutor(thread_.getEventBase(), open(port)));
  }

  thrift::AdjacencyDatabase
  nextPublication() {
    return folly::coro::blockingWait(co_withExecutor(
        thread_.getEventBase(),
        folly::coro::timeout(readNext(), kConvergence)));
  }

 private:
  folly::coro::movable_task<thrift::AdjacencyDatabase>
  open(uint16_t port) {
    client_ =
        std::make_unique<StreamClient>(connect(*thread_.getEventBase(), port));
    thrift::KeyDumpParams filter;
    filter.keys() = {"^adj:dut$"};
    filter.ignoreTtl() = true;
    const std::set<std::string> areas{kArea};
    auto reply = co_await folly::coro::timeout(
        client_->co_subscribeAndGetAreaKvStores(filter, areas), kRpcTimeout);
    stream_.emplace(std::move(reply.stream).toAsyncGenerator());
    for (const auto& publication : reply.response) {
      if (auto db = readPublication(publication)) {
        co_return std::move(*db);
      }
    }
    throw std::runtime_error("KvStore snapshot did not contain adj:dut");
  }

  folly::coro::movable_task<thrift::AdjacencyDatabase>
  readNext() {
    while (auto next = co_await stream_->next()) {
      if (auto db = readPublication(*next)) {
        co_return std::move(*db);
      }
    }
    throw std::runtime_error("KvStore stream ended before the adj:dut update");
  }

  std::optional<thrift::AdjacencyDatabase>
  readPublication(const thrift::Publication& publication) {
    if (*publication.area() != kArea) {
      return std::nullopt;
    }
    const auto it = publication.keyVals()->find(kAdjKey);
    if (it == publication.keyVals()->end() || !it->second.value() ||
        *it->second.version() <= version_) {
      return std::nullopt;
    }
    const auto& value = it->second;
    EXPECT_EQ(kDut, *value.originatorId());
    version_ = *value.version();
    return apache::thrift::CompactSerializer::deserialize<
        thrift::AdjacencyDatabase>(*value.value());
  }

  folly::ScopedEventBaseThread thread_;
  std::unique_ptr<StreamClient> client_;
  std::optional<folly::coro::AsyncGenerator<thrift::Publication&&>> stream_;
  int64_t version_{0};
};

struct LinkFields {
  int32_t metric{kBaseMetric};
  int32_t increment{0};
  bool overloaded{false};
};

struct AdjacencyFields {
  int32_t nodeIncrement{0};
  bool nodeOverloaded{false};
  LinkFields alpha{};
  LinkFields beta{};
  LinkFields gamma{};
};

void
expectLink(
    const thrift::AdjacencyDatabase& db,
    const char* peer,
    const char* interfaceName,
    LinkFields expected) {
  SCOPED_TRACE(interfaceName);
  const auto adj = std::ranges::find_if(*db.adjacencies(), [&](const auto& a) {
    return *a.otherNodeName() == peer && *a.ifName() == interfaceName;
  });
  ASSERT_NE(db.adjacencies()->end(), adj);
  EXPECT_EQ(expected.metric, *adj->metric());
  EXPECT_EQ(expected.increment, *adj->linkMetricIncrementVal());
  EXPECT_EQ(expected.overloaded, *adj->isOverloaded());
}

void
expectAdjacencies(
    const thrift::AdjacencyDatabase& db, const AdjacencyFields& expected) {
  EXPECT_EQ(kDut, *db.thisNodeName());
  EXPECT_EQ(kArea, *db.area());
  EXPECT_EQ(expected.nodeIncrement, *db.nodeMetricIncrementVal());
  EXPECT_EQ(expected.nodeOverloaded, *db.isOverloaded());
  ASSERT_EQ(3, db.adjacencies()->size());
  expectLink(db, kAlpha, kAlphaIf, expected.alpha);
  expectLink(db, kBeta, kBetaIf, expected.beta);
  expectLink(db, kGamma, kGammaIf, expected.gamma);
}

class LinkControlsE2ETest : public testing::Test {
 protected:
  void
  SetUp() override {
    lab_.start();
    ASSERT_NO_FATAL_FAILURE(expectRoutes({kAlpha, kBeta}));
    ctrl_ = std::make_unique<CtrlClient>(connect(evb_, lab_.controlPort()));
    ASSERT_NO_FATAL_FAILURE(
        expectAdjacencies(adjacencies_.snapshot(lab_.controlPort()), {}));
  }

  void
  expectUpdate(const char* phase, const AdjacencyFields& expected) {
    SCOPED_TRACE(phase);
    expectAdjacencies(adjacencies_.nextPublication(), expected);
  }

  void
  expectRoutes(
      const std::vector<std::string>& primary,
      const std::vector<std::string>& secondary = {kBeta, kGamma}) {
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kPrimary, primary, kConvergence))
        << kPrimary << " expected via " << testing::PrintToString(primary);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kSecondary, secondary, kConvergence))
        << kSecondary << " expected via " << testing::PrintToString(secondary);
    ASSERT_TRUE(lab_.awaitProgrammedRoute(kControl, {kBeta}, kConvergence))
        << kControl;
  }

  OpenrE2eLab lab_{makeTopology()};
  folly::EventBase evb_;
  std::unique_ptr<CtrlClient> ctrl_;
  AdjacencyObserver adjacencies_;
};

TEST_F(LinkControlsE2ETest, NodeAndInterfaceIncrementsStackAndRespectCap) {
  ctrl_->sync_setNodeInterfaceMetricIncrement(3);
  expectUpdate(
      "node increment",
      {.nodeIncrement = 3, .alpha = {8}, .beta = {8}, .gamma = {8}});
  expectRoutes({kAlpha, kBeta});

  ctrl_->sync_setInterfaceMetricIncrement(kAlphaIf, 4);
  expectUpdate(
      "stacked increments",
      {.nodeIncrement = 3, .alpha = {12, 4}, .beta = {8}, .gamma = {8}});
  expectRoutes({kBeta});

  ctrl_->sync_setNodeInterfaceMetricIncrement(12);
  expectUpdate(
      "alpha capped",
      {.nodeIncrement = 12,
       .alpha = {kAlphaCap, 4},
       .beta = {17},
       .gamma = {17}});
  expectRoutes({kAlpha});

  ctrl_->sync_unsetNodeInterfaceMetricIncrement();
  expectUpdate("interface increment alone", {.alpha = {9, 4}});
  expectRoutes({kBeta});

  ctrl_->sync_unsetInterfaceMetricIncrement(kAlphaIf);
  expectUpdate("both increments cleared", {});
  expectRoutes({kAlpha, kBeta});
}

TEST_F(LinkControlsE2ETest, AdjacencyOverrideWinsAndClearRestoresStack) {
  ctrl_->sync_setInterfaceMetric(kAlphaIf, 7);
  expectUpdate("interface override", {.alpha = {7}});
  expectRoutes({kBeta});

  ctrl_->sync_setNodeInterfaceMetricIncrement(3);
  expectUpdate(
      "node increment on interface override",
      {.nodeIncrement = 3, .alpha = {10}, .beta = {8}, .gamma = {8}});

  ctrl_->sync_setInterfaceMetricIncrement(kAlphaIf, 4);
  const AdjacencyFields stacked{
      .nodeIncrement = 3, .alpha = {14, 4}, .beta = {8}, .gamma = {8}};
  expectUpdate("both increments on interface override", stacked);
  expectRoutes({kBeta});

  ctrl_->sync_setAdjacencyMetric(kAlphaIf, kAlpha, 30);
  expectUpdate(
      "adjacency override capped",
      {.nodeIncrement = 3, .alpha = {kAlphaCap, 4}, .beta = {8}, .gamma = {8}});
  expectRoutes({kBeta});

  ctrl_->sync_setAdjacencyMetric(kAlphaIf, kAlpha, 6);
  expectUpdate(
      "explicit adjacency override",
      {.nodeIncrement = 3, .alpha = {6, 4}, .beta = {8}, .gamma = {8}});
  expectRoutes({kAlpha});

  ctrl_->sync_unsetAdjacencyMetric(kAlphaIf, kAlpha);
  expectUpdate("stack restored", stacked);
  expectRoutes({kBeta});
}

TEST_F(LinkControlsE2ETest, BulkIncrementsRejectUnknownInterfaceAtomically) {
  const std::vector<std::string> valid{kAlphaIf, kGammaIf};
  const std::vector<std::string> mixed{kAlphaIf, kMissingIf, kGammaIf};

  // A node-level change publishes the state after the acknowledged no-op.
  ctrl_->sync_setInterfaceMetricIncrementMulti(mixed, 7);
  ctrl_->sync_setNodeInterfaceMetricIncrement(2);
  expectUpdate(
      "mixed set left both interfaces unchanged",
      {.nodeIncrement = 2, .alpha = {7}, .beta = {7}, .gamma = {7}});
  expectRoutes({kAlpha, kBeta});

  ctrl_->sync_setInterfaceMetricIncrementMulti(valid, 7);
  expectUpdate(
      "valid bulk set",
      {.nodeIncrement = 2, .alpha = {14, 7}, .beta = {7}, .gamma = {14, 7}});
  expectRoutes({kBeta}, {kBeta});

  ctrl_->sync_unsetInterfaceMetricIncrementMulti(mixed);
  ctrl_->sync_unsetNodeInterfaceMetricIncrement();
  expectUpdate(
      "mixed unset left both increments in place",
      {.alpha = {12, 7}, .gamma = {12, 7}});
  expectRoutes({kBeta}, {kBeta});

  ctrl_->sync_unsetInterfaceMetricIncrementMulti(valid);
  expectUpdate("valid bulk unset", {});
  expectRoutes({kAlpha, kBeta});
}

TEST_F(LinkControlsE2ETest, NodeOverloadPublishesAndAllowsDirectRoutes) {
  constexpr char kNewDirect[] = "2001:db8:73::/64";
  ctrl_->sync_setNodeOverload();
  expectUpdate("node overload set", {.nodeOverloaded = true});
  lab_.advertisePrefix(kAlpha, kNewDirect);
  ASSERT_TRUE(lab_.awaitProgrammedRoute(kNewDirect, {kAlpha}, kConvergence));
  expectRoutes({kAlpha, kBeta});

  ctrl_->sync_unsetNodeOverload();
  expectUpdate("node overload cleared", {});
  expectRoutes({kAlpha, kBeta});
  EXPECT_TRUE(lab_.awaitProgrammedRoute(kNewDirect, {kAlpha}, kConvergence));
}

} // namespace
} // namespace openr::e2e
