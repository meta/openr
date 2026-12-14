/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

#include <openr/if/gen-cpp2/Types_types.h>

namespace openr::e2e {

struct ReceivedPrefix {
  std::int64_t version;
  std::string originator;
  thrift::PrefixDatabase database;
};

class PeerPrefixReader {
 public:
  PeerPrefixReader(
      std::uint16_t controlPort, const std::string& peer, std::string area);
  ~PeerPrefixReader();

  std::optional<ReceivedPrefix> read(
      std::string_view origin, std::string_view prefix);

 private:
  class Impl;
  std::unique_ptr<Impl> impl_;
};

} // namespace openr::e2e
