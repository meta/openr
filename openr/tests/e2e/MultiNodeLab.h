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

namespace openr::e2e {

// Same-area chain A--B--S. A and B run Open/R. S is a synthetic peer of B.
class MultiNodeLab final {
 public:
  enum class Node { A, B, S };
  // Only the default IPv6 fixture attaches S to B.
  enum class TransitMode { IPV6_ONLY, NATIVE_IPV4, IPV4_OVER_IPV6 };

  MultiNodeLab();
  explicit MultiNodeLab(TransitMode mode);
  ~MultiNodeLab();

  void setPrefix(Node origin, const std::string& cidr, bool advertised);
  void setTransitLink(bool isUp);
  void setTransitAddress(Node node, const std::string& cidr, bool isPresent);
  uint16_t controlPort(Node observer) const;
  uint16_t kvStorePort(Node observer) const;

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
