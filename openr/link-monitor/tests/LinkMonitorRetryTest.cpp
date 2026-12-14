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
#include <deque>
#include <memory>
#include <mutex>
#include <optional>
#include <thread>
#include <utility>

#include <folly/io/async/EventBase.h>
#include <folly/testing/TestUtil.h>
#include <gtest/gtest.h>

#include <openr/common/LsdbTypes.h>
#include <openr/config-store/PersistentStore.h>
#include <openr/config/Config.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/link-monitor/LinkMonitor.h>
#include <openr/messaging/ReplicateQueue.h>
#include <openr/tests/mocks/MockNetlinkProtocolSocket.h>
#include <openr/tests/mocks/NetlinkEventsInjector.h>
#include <openr/tests/utils/Utils.h>

namespace openr {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
constexpr auto kInitialBackoff = 2s;
constexpr auto kMaxBackoff = 8s;

class LinkMonitorRetryTest : public testing::Test {
 protected:
  void
  SetUp() override {
    auto config =
        getBasicOpenrConfig("dut", {createAreaConfig("0", {".*"}, {"test.*"})});
    config.persistent_config_store_path() = (temp_.path() / "store").string();
    config.link_monitor_config()->linkflap_initial_backoff_ms() =
        std::chrono::milliseconds{kInitialBackoff}.count();
    config.link_monitor_config()->linkflap_max_backoff_ms() =
        std::chrono::milliseconds{kMaxBackoff}.count();
    auto cfg = std::make_shared<Config>(config);
    store_ = std::make_unique<PersistentStore>(cfg, /*dryrun=*/true);
    storeThread_ = std::thread{[this] { store_->run(); }};
    store_->waitUntilRunning();

    monitor_ = std::make_unique<LinkMonitor>(
        cfg,
        &socket_,
        store_.get(),
        interfaces_,
        prefixes_,
        peers_,
        logs_,
        keyRequests_,
        kvUpdates_.getReader(),
        neighbors_.getReader(),
        socket_.getReader());
    auto reader = interfaces_.getReader();
    observerThread_ = std::thread{[this, reader]() mutable {
      while (auto db = reader.get()) {
        {
          std::lock_guard lock{mutex_};
          publications_.push_back(std::move(db.value()));
        }
        changed_.notify_all();
      }
    }};
    monitorThread_ = std::thread{[this] { monitor_->run(); }};
    monitor_->waitUntilRunning();
  }

  void
  TearDown() override {
    socket_.closeQueue();
    neighbors_.close();
    kvUpdates_.close();
    monitor_->stop();
    monitorThread_.join();
    monitor_.reset();
    interfaces_.close();
    observerThread_.join();
    store_->stop();
    storeThread_.join();
  }

  void
  carrier(const InterfaceInfo& link, bool up) {
    injector_.sendLinkEvent(link.ifName, link.ifIndex, up);
  }

  template <typename Match>
  std::optional<InterfaceDatabase>
  awaitUpdate(Clock::time_point deadline, Match match) {
    std::unique_lock lock{mutex_};
    while (changed_.wait_until(
        lock, deadline, [&] { return !publications_.empty(); })) {
      auto update = std::move(publications_.front());
      publications_.pop_front();
      if (match(update)) {
        return update;
      }
    }
    return std::nullopt;
  }

 private:
  folly::test::TemporaryDirectory temp_;
  folly::EventBase netlinkEvb_;
  fbnl::MockNetlinkProtocolSocket socket_{&netlinkEvb_};
  NetlinkEventsInjector injector_{&socket_};
  messaging::ReplicateQueue<InterfaceDatabase> interfaces_;
  messaging::ReplicateQueue<PrefixEvent> prefixes_;
  messaging::ReplicateQueue<PeerEvent> peers_;
  messaging::ReplicateQueue<LogSample> logs_;
  messaging::ReplicateQueue<KeyValueRequest> keyRequests_;
  messaging::ReplicateQueue<KvStorePublication> kvUpdates_;
  messaging::ReplicateQueue<NeighborInitEvent> neighbors_;
  std::unique_ptr<PersistentStore> store_;
  std::unique_ptr<LinkMonitor> monitor_;
  std::thread storeThread_;
  std::thread monitorThread_;
  std::thread observerThread_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::deque<InterfaceDatabase> publications_;
};

bool
hasUp(const InterfaceDatabase& db, const InterfaceInfo& link) {
  return std::ranges::any_of(db, [&](const auto& info) {
    return info.ifName == link.ifName && info.isUp;
  });
}

TEST_F(LinkMonitorRetryTest, AdvertisesShortBackoffBeforeLongBackoff) {
  carrier(InterfaceInfo{"test-a", /*isUp=*/true, 101, {}}, /*up=*/true);
  carrier(InterfaceInfo{"test-b", /*isUp=*/true, 102, {}}, /*up=*/true);
  const auto initial = awaitUpdate(Clock::now() + 5s, [](const auto& db) {
    return db.size() == 2 && std::ranges::all_of(db, &InterfaceInfo::isUp);
  });
  ASSERT_TRUE(initial);
  /* Use publish order to exercise the case where the long link is last. */
  const auto& shortLink = initial->front();
  const auto& longLink = initial->back();

  carrier(longLink, /*up=*/false);
  ASSERT_TRUE(awaitUpdate(Clock::now() + 1s, [&](const auto& db) {
    return hasUp(db, shortLink) && !hasUp(db, longLink);
  }));
  carrier(longLink, /*up=*/true);
  carrier(longLink, /*up=*/false);
  carrier(longLink, /*up=*/true);
  const auto shortDown = Clock::now();
  carrier(shortLink, /*up=*/false);
  carrier(shortLink, /*up=*/true);
  ASSERT_TRUE(awaitUpdate(shortDown + 1s, [&](const auto& db) {
    return !hasUp(db, shortLink) && !hasUp(db, longLink);
  }));

  const auto first =
      awaitUpdate(shortDown + kInitialBackoff + 1s, [&](const auto& db) {
        return hasUp(db, shortLink) || hasUp(db, longLink);
      });
  ASSERT_TRUE(first) << "No interface readmitted at the shorter backoff";
  EXPECT_TRUE(hasUp(*first, shortLink));
  EXPECT_FALSE(hasUp(*first, longLink));
}

} // namespace
} // namespace openr
