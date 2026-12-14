/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/scenarios/observers/PeerPrefixReader.h>

#include <stdexcept>
#include <utility>

#include <folly/IPAddress.h>
#include <folly/io/async/AsyncSocket.h>
#include <folly/io/async/EventBase.h>
#include <thrift/lib/cpp2/async/RocketClientChannel.h>
#include <thrift/lib/cpp2/protocol/Serializer.h>

#include <openr/common/LsdbTypes.h>
#include <openr/if/gen-cpp2/KvStoreServiceAsyncClient.h>
#include <openr/if/gen-cpp2/KvStore_types.h>
#include <openr/if/gen-cpp2/OpenrCtrlAsyncClient.h>

namespace openr::e2e {
namespace {

constexpr int kRpcTimeoutMs = 5000;

apache::thrift::RocketClientChannel::Ptr
connect(folly::EventBase& evb, std::uint16_t port) {
  auto socket = folly::AsyncSocket::newSocket(&evb, "::1", port, kRpcTimeoutMs);
  auto channel =
      apache::thrift::RocketClientChannel::newChannel(std::move(socket));
  channel->setTimeout(kRpcTimeoutMs);
  return channel;
}

std::uint16_t
receiverPort(
    folly::EventBase& evb,
    std::uint16_t controlPort,
    const std::string& peer,
    const std::string& area) {
  apache::thrift::Client<thrift::OpenrCtrl> control{connect(evb, controlPort)};
  thrift::PeersMap peers;
  control.sync_getKvStorePeersArea(peers, area);
  return static_cast<std::uint16_t>(*peers.at(peer).ctrlPort());
}

} // namespace

class PeerPrefixReader::Impl {
 public:
  Impl(std::uint16_t controlPort, const std::string& peer, std::string area)
      : area{std::move(area)},
        client{connect(evb, receiverPort(evb, controlPort, peer, this->area))} {
  }

  const std::string area;
  folly::EventBase evb;
  apache::thrift::Client<thrift::KvStoreService> client;
};

PeerPrefixReader::PeerPrefixReader(
    std::uint16_t controlPort, const std::string& peer, std::string area)
    : impl_{std::make_unique<Impl>(controlPort, peer, std::move(area))} {}

PeerPrefixReader::~PeerPrefixReader() = default;

std::optional<ReceivedPrefix>
PeerPrefixReader::read(std::string_view origin, std::string_view prefix) {
  const auto key = PrefixKey(
                       std::string{origin},
                       folly::IPAddress::createNetwork(prefix),
                       impl_->area)
                       .getPrefixKeyV2();
  thrift::Publication publication;
  impl_->client.sync_getKvStoreKeyValsArea(publication, {key}, impl_->area);
  if (*publication.area() != impl_->area) {
    throw std::runtime_error("KvStore receiver returned a different area");
  }
  const auto it = publication.keyVals()->find(key);
  if (it == publication.keyVals()->end() || !it->second.value()) {
    return std::nullopt;
  }
  return ReceivedPrefix{
      *it->second.version(),
      *it->second.originatorId(),
      apache::thrift::CompactSerializer::deserialize<thrift::PrefixDatabase>(
          *it->second.value())};
}

} // namespace openr::e2e
