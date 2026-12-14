/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>

#include <openr/tests/mocks/MockNetlinkFibHandler.h>

namespace openr {
class FakeKvStoreHandler;
namespace thrift {
class FabricConfig;
}
} // namespace openr

namespace openr::e2e {

// Real-router chain, BBF pair, or same-area triangle.
class MultiNodeLab final {
 public:
  enum class Node { A, B, S, C };
  // Only the default IPv6 fixture attaches S to B.
  enum class TransitMode {
    IPV6_ONLY,
    NATIVE_IPV4,
    IPV4_OVER_IPV6,
    IPV6_TRIANGLE,
  };

  struct BbfConfig {
    std::string spineName;
    std::string leafName;
    std::string ebName;
    std::shared_ptr<FakeKvStoreHandler> ebStore;
  };

  MultiNodeLab();
  explicit MultiNodeLab(TransitMode mode);
  MultiNodeLab(const BbfConfig& bbf, const thrift::FabricConfig& fabric);
  ~MultiNodeLab();

  void setPrefix(Node origin, const std::string& cidr, bool advertised);
  void setTransitLink(bool isUp);
  void cutTransitAt(Node node);
  void bringUpExternalLink();
  void setSyncLane(bool isUp);
  void setTransitAddress(Node node, const std::string& cidr, bool isPresent);
  uint16_t controlPort(Node observer) const;
  uint16_t kvStorePort(Node observer) const;
  uint16_t fibPort(Node observer) const;

  using Timeout = std::chrono::milliseconds;
  bool awaitAPrefixAtS(
      const std::string& cidr, bool advertised, Timeout timeout) const;
  std::optional<MockNetlinkFibHandler::UnicastCall> awaitFibCall(
      Node observer, Timeout timeout);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace openr::e2e
