/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <gtest/gtest.h>

#include <string>

#include <folly/container/F14Map.h>
#include <openr/common/LsdbUtil.h>
#include <openr/common/NetworkUtil.h>
#include <openr/decision/SpfSolver.h>
#include <openr/decision/tests/Consts.h>

namespace openr {
namespace {

TEST(SpfSolver, PreservesSelectedPrefixWeightForRedistribution) {
  const std::string nodeName{"1"};
  SpfSolver solver{
      nodeName, /*enableV4=*/false, /*enableBestRouteSelection=*/true};
  folly::F14FastMap<std::string, LinkState> areas;
  auto& linkState =
      areas.try_emplace(kTestingAreaName.t, kTestingAreaName, nodeName)
          .first->second;
  linkState.updateAdjacencyDatabase(
      createAdjDb("1", {adj12}, 0), kTestingAreaName);
  linkState.updateAdjacencyDatabase(
      createAdjDb("2", {adj21}, 0), kTestingAreaName);

  PrefixState state;
  auto weighted = createPrefixEntry(addr1, thrift::PrefixType::LOOPBACK);
  weighted.weight() = 7;
  const auto unweighted =
      createPrefixEntry(addr2, thrift::PrefixType::LOOPBACK);
  for (const auto& entry : {weighted, unweighted}) {
    state.updatePrefix(
        PrefixKey("2", toIPNetwork(*entry.prefix()), kTestingAreaName.t),
        entry);
  }

  const auto routes = solver.buildRouteDb(nodeName, areas, state);
  ASSERT_TRUE(routes);
  ASSERT_EQ(2, routes->unicastRoutes.size());
  const auto& route = routes->unicastRoutes.at(toIPNetwork(addr1));
  EXPECT_EQ(
      weighted.weight().to_optional(),
      route.bestPrefixEntry.weight().to_optional());
  ASSERT_EQ(1, route.nexthops.size());
  EXPECT_EQ(0, *route.nexthops.begin()->weight());
  EXPECT_FALSE(routes->unicastRoutes.at(toIPNetwork(addr2))
                   .bestPrefixEntry.weight()
                   .has_value());
}

} // namespace
} // namespace openr
