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
#include <optional>
#include <string_view>

#include <gtest/gtest.h>

#include <openr/common/NetworkUtil.h>
#include <openr/if/gen-cpp2/Platform_types.h>
#include <openr/tests/e2e/OpenrE2e.h>

namespace openr::e2e {

using SparkTestClock = std::chrono::steady_clock;

inline std::optional<OpenrE2eLab::FibServiceCall>
nextFibWrite(OpenrE2eLab& lab, SparkTestClock::time_point deadline) {
  const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(
      deadline - SparkTestClock::now());
  if (remaining <= std::chrono::milliseconds::zero()) {
    return std::nullopt;
  }
  return lab.awaitFibServiceCall(remaining);
}

inline bool
mentionsPrefix(
    const OpenrE2eLab::FibServiceCall& call, std::string_view prefix) {
  return std::ranges::find(call.prefixes, prefix) != call.prefixes.end();
}

inline void
expectSparkFibWrite(
    const OpenrE2eLab::FibServiceCall& call, std::string_view method) {
  EXPECT_EQ(method, call.method);
  EXPECT_EQ(static_cast<std::int16_t>(thrift::FibClient::OPENR), call.clientId);
  EXPECT_TRUE(call.accepted);
}

inline void
expectSparkNextHop(
    const OpenrE2eLab::FibServiceCall& call,
    const char* prefix,
    const char* ifName,
    const char* ip) {
  const auto route = std::ranges::find_if(call.routes, [&](const auto& entry) {
    return toIPNetwork(*entry.dest()) == toIPNetwork(toIpPrefix(prefix));
  });
  ASSERT_NE(call.routes.end(), route) << prefix;
  ASSERT_EQ(1, route->nextHops()->size()) << prefix;
  const auto& addr = *route->nextHops()->front().address();
  EXPECT_EQ(ifName, addr.ifName().value_or(""));
  EXPECT_EQ(ip, toIPAddress(addr).str());
}

inline void
expectSparkRouteAdd(
    OpenrE2eLab& lab,
    const char* prefix,
    const char* ifName,
    const char* ip,
    SparkTestClock::time_point deadline) {
  while (const auto call = nextFibWrite(lab, deadline)) {
    if (mentionsPrefix(*call, prefix)) {
      expectSparkFibWrite(*call, "addUnicastRoutes");
      expectSparkNextHop(*call, prefix, ifName, ip);
      return;
    }
  }
  FAIL() << "No FibService add for " << prefix;
}

} // namespace openr::e2e
