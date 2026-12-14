/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/OpenrE2e.h>
#include <openr/tests/e2e/scenarios/observers/PeerPrefixReader.h>

namespace openr::e2e {
namespace {

using namespace std::chrono_literals;
using Clock = std::chrono::steady_clock;
using FibCall = OpenrE2eLab::FibServiceCall;
constexpr auto kTimeout = 25s;
constexpr auto kOpenr = static_cast<std::int16_t>(thrift::FibClient::OPENR);
constexpr char kDut[] = "dut";
constexpr char kPeer[] = "observer";
constexpr char kArea[] = "0";
constexpr char kLocator[] = "2001:db8:aa10::/48";
constexpr char kSibling[] = "2001:db8:bb10::/48";
constexpr char kUngated[] = "2001:db8:cc10::/48";
constexpr char kLearned[] = "2001:db8:ee10::/64";

thrift::OriginatedPrefix
origin(const char* prefix, bool installToFib) {
  thrift::OriginatedPrefix entry;
  entry.prefix() = prefix;
  entry.install_to_fib() = installToFib;
  entry.minimum_supporting_routes() = 0;
  return entry;
}

void
configure(thrift::OpenrConfig& config) {
  config.enable_rib_policy() = false;
  config.originated_prefixes() = std::vector{
      origin(kLocator, /*installToFib=*/true),
      origin(kSibling, /*installToFib=*/true),
      origin(kUngated, /*installToFib=*/false)};
}

bool
acceptedDiscard(const FibCall& call, const char* prefix) {
  return std::ranges::find(call.acceptedPrefixes, prefix) !=
      call.acceptedPrefixes.end() &&
      std::ranges::any_of(call.routes, [prefix](const auto& route) {
           return *route.dest() == toIpPrefix(prefix) &&
               route.nextHops()->empty();
         });
}

class FibJournal {
 public:
  explicit FibJournal(OpenrE2eLab& lab) : lab_{lab} {
    lab_.startFibServiceObservation();
  }

  template <typename Predicate>
  std::optional<FibCall>
  until(Predicate predicate) {
    const auto deadline = Clock::now() + kTimeout;
    for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
      auto call = lab_.awaitFibServiceCall(
          std::chrono::ceil<std::chrono::milliseconds>(deadline - now));
      if (!call) {
        break;
      }
      calls_ << call->method << " accepted=" << call->accepted
             << " prefixes=" << testing::PrintToString(call->prefixes)
             << " failed adds="
             << testing::PrintToString(call->failedAddPrefixes) << "\n";
      if (call->clientId == kOpenr && predicate(*call)) {
        return call;
      }
    }
    ADD_FAILURE() << calls_.GetString();
    return std::nullopt;
  }

 private:
  OpenrE2eLab& lab_;
  testing::Message calls_;
};

TEST(FibOriginResyncE2ETest, AdvertisedLocatorRecoversAfterTypedRejection) {
  OpenrE2eLab lab{kDut, configure};
  lab.addPeer(kPeer);
  FibJournal initial{lab};
  lab.start();
  ASSERT_TRUE(initial.until([](const FibCall& call) {
    return call.method == "syncFib" && call.accepted &&
        acceptedDiscard(call, kLocator) && acceptedDiscard(call, kSibling);
  }));
  for (const auto* prefix : {kLocator, kSibling, kUngated}) {
    ASSERT_TRUE(
        lab.awaitPeerPrefix(kPeer, prefix, /*isAdvertised=*/true, kTimeout))
        << prefix;
  }
  PeerPrefixReader peer{lab.controlPort(), kPeer, kArea};
  const auto locator = peer.read(kDut, kLocator);
  const auto sibling = peer.read(kDut, kSibling);
  const auto ungated = peer.read(kDut, kUngated);
  ASSERT_TRUE(locator && sibling && ungated);
  EXPECT_EQ(kDut, locator->originator);
  EXPECT_FALSE(*locator->database.deletePrefix());

  lab.advertisePrefix(kPeer, kLearned);
  ASSERT_TRUE(lab.awaitProgrammedRoute(kLearned, {kPeer}, kTimeout));
  FibJournal recovery{lab};
  lab.setFibServiceRejectedPrefixes({kLocator, kLearned});
  lab.restartFibService();
  const auto rejected = recovery.until(
      [](const FibCall& call) { return call.method == "syncFib"; });
  ASSERT_TRUE(rejected);
  EXPECT_FALSE(rejected->accepted);
  EXPECT_TRUE(acceptedDiscard(*rejected, kSibling));
  auto failed = rejected->failedAddPrefixes;
  std::ranges::sort(failed);
  EXPECT_EQ((std::vector<std::string>{kLocator, kLearned}), failed);

  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeer, kLocator, /*isAdvertised=*/false, kTimeout));
  const auto tombstone = peer.read(kDut, kLocator);
  ASSERT_TRUE(tombstone);
  EXPECT_TRUE(*tombstone->database.deletePrefix());
  EXPECT_GT(tombstone->version, locator->version);

  lab.setFibServiceRejectedPrefixes({});
  ASSERT_TRUE(lab.awaitProgrammedRoute(kLearned, {kPeer}, kTimeout));
  ASSERT_TRUE(recovery.until(
      [](const FibCall& call) { return acceptedDiscard(call, kLocator); }));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kLocator, {}, 0ms));
  EXPECT_TRUE(lab.awaitProgrammedRoute(kSibling, {}, 0ms));
  ASSERT_TRUE(
      lab.awaitPeerPrefix(kPeer, kLocator, /*isAdvertised=*/true, kTimeout));
  const auto recovered = peer.read(kDut, kLocator);
  const auto liveSibling = peer.read(kDut, kSibling);
  const auto liveUngated = peer.read(kDut, kUngated);
  ASSERT_TRUE(recovered && liveSibling && liveUngated);
  EXPECT_GT(recovered->version, tombstone->version);
  EXPECT_EQ(locator->database, recovered->database);
  ASSERT_EQ(1, recovered->database.prefixEntries()->size());
  EXPECT_EQ(
      thrift::PrefixType::CONFIG,
      *recovered->database.prefixEntries()->front().type());
  EXPECT_EQ(sibling->version, liveSibling->version);
  EXPECT_EQ(sibling->database, liveSibling->database);
  EXPECT_EQ(ungated->version, liveUngated->version);
  EXPECT_EQ(ungated->database, liveUngated->database);
}

} // namespace
} // namespace openr::e2e
