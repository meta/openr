/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/coro/Task.h>
#include <folly/coro/Timeout.h>
#include <folly/io/async/AsyncSocket.h>
#include <gtest/gtest.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/OpenrConfig_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlCppAsyncClient.h>
#include <openr/if/gen-cpp2/Types_types.h>
#include <openr/tests/e2e/TopologyBuilder.h>

namespace openr::e2e::fib_stream_test {

using Client = apache::thrift::Client<thrift::OpenrCtrlCpp>;
using Clock = std::chrono::steady_clock;
inline constexpr std::chrono::milliseconds kDeadline{5000};
inline constexpr std::chrono::seconds kConvergence{30};
inline constexpr char kDut[] = "stream-dut";
inline constexpr char kPeer[] = "stream-peer";
inline constexpr char kInterface[] = "dut-peer";
inline constexpr char kNextHop[] = "fe80::2";

inline Client
connect(folly::EventBase& eb, std::uint16_t port) {
  auto socket =
      folly::AsyncSocket::newSocket(&eb, "::1", port, kDeadline.count());
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kDeadline.count());
  return Client{std::move(channel)};
}

inline Topology
makeTopology() {
  NodeOptions node;
  node.customizeConfig = [](thrift::OpenrConfig& config) {
    config.enable_ctrl_thrift_server_limits() = true;
  };
  LinkOptions link;
  link.first.interfaceName = kInterface;
  link.first.addresses = {
      folly::IPAddress::createNetwork("fe80::1/64", -1, /*mask=*/false)};
  link.second.addresses = {
      folly::IPAddress::createNetwork("fe80::2/64", -1, /*mask=*/false)};
  return TopologyBuilder{"fib-stream-cap"}
      .realNode(kDut, node)
      .syntheticNode(kPeer)
      .link(kDut, kPeer, link)
      .build();
}

inline thrift::IpPrefix
prefix(const char* cidr) {
  return toIpPrefix(folly::IPAddress::createNetwork(cidr));
}

inline const thrift::UnicastRoute&
unicast(const thrift::UnicastRoute& route) {
  return route;
}

inline const thrift::UnicastRoute&
unicast(const thrift::UnicastRouteDetail& route) {
  return *route.unicastRoute();
}

inline void
expectNextHop(const thrift::UnicastRoute& route, std::string_view observer) {
  ASSERT_EQ(1, route.nextHops()->size()) << observer;
  const auto& address = *route.nextHops()->front().address();
  EXPECT_EQ(kInterface, address.ifName().value_or("")) << observer;
  EXPECT_EQ(folly::IPAddress{kNextHop}, toIPAddress(address)) << observer;
}

/* Match an ordered event on a named external stream within one deadline. */
template <typename Reader>
folly::coro::movable_task<void>
expectRouteEvent(
    Reader& reader, const char* cidr, bool add, std::string_view observer) {
  const auto target = prefix(cidr);
  const auto deadline = Clock::now() + kDeadline;
  for (auto now = Clock::now(); now < deadline; now = Clock::now()) {
    const auto left =
        std::chrono::ceil<std::chrono::milliseconds>(deadline - now);
    auto delta = co_await folly::coro::timeout(reader.next(), left);
    if (!delta) {
      break;
    }
    const auto& updates = *delta->unicastRoutesToUpdate();
    const auto& deletes = *delta->unicastRoutesToDelete();
    auto update = std::ranges::find_if(updates, [&](const auto& route) {
      return *unicast(route).dest() == target;
    });
    const bool deleted = std::ranges::find(deletes, target) != deletes.end();
    if (update == updates.end() && !deleted) {
      continue;
    }
    if (add != (update != updates.end()) || add == deleted) {
      throw std::runtime_error(
          std::string{observer} + " saw an unexpected change for " + cidr);
    }
    if (add) {
      expectNextHop(unicast(*update), observer);
    }
    co_return;
  }
  throw std::runtime_error(std::string{observer} + " missed " + cidr);
}

} // namespace openr::e2e::fib_stream_test
