/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/e2e/OpenrE2eInternal.h>

#include <algorithm>
#include <map>
#include <stdexcept>
#include <string>
#include <utility>

#include <folly/IPAddress.h>

#include <openr/tests/e2e/DirectMutationPlanner.h>
#include <openr/tests/e2e/OpenrModuleGraph.h>
#include <openr/tests/e2e/TopologyMaterializer.h>
#include <openr/tests/e2e/TopologyMutator.h>
#include <openr/tests/mocks/MockIoProvider.h>

namespace openr::e2e {

void
OpenrE2eLab::Impl::advertisePrefix(
    const std::string& name, const std::string& cidr, PrefixOptions options) {
  requireStarted();
  if (!topology_) {
    if (options.area || !options.tags.empty() ||
        options.type != thrift::PrefixType::LOOPBACK ||
        options.attributes != PrefixAttributes{}) {
      throw std::invalid_argument("Prefix options require a topology lab");
    }
    peer(name).synthetic->advertisePrefix(cidr);
    return;
  }
  const auto& node = topology_->node(name);
  if (node.kind == NodeKind::REAL) {
    throw std::invalid_argument("Use advertiseLocalPrefix for the real router");
  }
  mutateTopology(
      AdvertisePrefix{
          name,
          PrefixSpec{
              folly::IPAddress::createNetwork(cidr),
              options.type,
              options.area.value_or(node.areas.front()),
              std::move(options.tags),
              std::move(options.attributes)}});
}

void
OpenrE2eLab::Impl::withdrawPrefix(
    const std::string& name,
    const std::string& cidr,
    const PrefixOptions& options) {
  requireStarted();
  if (!topology_) {
    if (options.area || !options.tags.empty() ||
        options.type != thrift::PrefixType::LOOPBACK ||
        options.attributes != PrefixAttributes{}) {
      throw std::invalid_argument("Prefix options require a topology lab");
    }
    peer(name).synthetic->withdrawPrefix(cidr);
    return;
  }
  const auto& node = topology_->node(name);
  if (node.kind == NodeKind::REAL) {
    throw std::invalid_argument("Use withdrawLocalPrefix for the real router");
  }
  mutateTopology(
      WithdrawPrefix{
          name,
          folly::IPAddress::createNetwork(cidr),
          options.area.value_or(node.areas.front()),
          options.type});
}

void
OpenrE2eLab::Impl::setLinkUp(const std::string& name, bool isUp) {
  requireStarted();
  const auto& p = peer(name);
  if (topology_ && !p.linkName.empty()) {
    const auto& links = topology_->links();
    const bool isNamedLink =
        std::any_of(links.begin(), links.end(), [&](const auto& link) {
          return link.name == p.linkName;
        });
    if (isNamedLink) {
      mutateTopology(SetLinkState{p.linkName, isUp});
    } else {
      setPeerState(name, isUp);
    }
    return;
  }
  platform_.setLink(p.dutIfName, p.dutIfIndex, isUp);
}

void
OpenrE2eLab::Impl::setPeerState(const std::string& node, bool isUp) {
  requireStarted();
  if (!topology_ || topology_->node(node).kind != NodeKind::SYNTHETIC) {
    throw std::invalid_argument(
        "Peer state requires a synthetic topology node");
  }
  mutateTopology(SetNodeState{node, isUp});
}

void
OpenrE2eLab::Impl::mutateTopology(TopologyMutation change) {
  requireStarted();
  if (!topology_) {
    throw std::logic_error("Named topology changes require a topology lab");
  }
  auto result = TopologyMutator::apply(*topology_, {std::move(change)});
  TopologyMaterializer materializer{topologyVersions_};
  const auto updates =
      materializer.diff(*topology_, result.topology, result.affectedNodes);

  for (const auto& action : planDirectMutations(*topology_, result.topology)) {
    if (action.target != DirectActionTarget::NODE || action.node != nodeName_) {
      continue;
    }
    if (const auto* metric = std::get_if<SetLinkMetric>(&action.mutation)) {
      const auto& link = result.topology.link(metric->link);
      const auto& endpoint =
          link.first.nodeName == nodeName_ ? link.first : link.second;
      controlClient_->sync_setInterfaceMetric(
          endpoint.interfaceName, metric->metric);
    } else if (
        const auto* overload = std::get_if<SetLinkOverload>(&action.mutation)) {
      const auto& link = result.topology.link(overload->link);
      const auto& endpoint =
          link.first.nodeName == nodeName_ ? link.first : link.second;
      if (overload->overloaded) {
        controlClient_->sync_setInterfaceOverload(endpoint.interfaceName);
      } else {
        controlClient_->sync_unsetInterfaceOverload(endpoint.interfaceName);
      }
    } else if (
        const auto* nodeOverload =
            std::get_if<SetNodeOverload>(&action.mutation)) {
      if (nodeOverload->overloaded) {
        controlClient_->sync_setNodeOverload();
      } else {
        controlClient_->sync_unsetNodeOverload();
      }
    }
  }

  bool connectionsChanged{false};
  for (auto& [name, peer] : peers_) {
    bool shouldConnect = result.topology.node(name).operational;
    const auto& links = result.topology.links();
    const auto link =
        std::find_if(links.begin(), links.end(), [&](const auto& item) {
          return item.name == peer.linkName;
        });
    if (link != links.end()) {
      shouldConnect = shouldConnect && link->operational;
    }
    if (peer.linkUp != shouldConnect) {
      peer.linkUp = shouldConnect;
      peer.synthetic->setOperational(shouldConnect);
      connectionsChanged = true;
    }
  }
  if (connectionsChanged) {
    ConnectedIfPairs links;
    std::map<std::string, bool> interfaceUp;
    for (const auto& [_, peer] : peers_) {
      interfaceUp[peer.dutIfName] |= peer.linkUp;
      if (peer.linkUp) {
        links[peer.dutIfName].emplace_back(peer.peerIfName, 0);
        links[peer.peerIfName].emplace_back(peer.dutIfName, 0);
      }
    }
    ioProvider_->setConnectedPairs(std::move(links));
    for (const auto& [_, peer] : peers_) {
      platform_.setLink(
          peer.dutIfName, peer.dutIfIndex, interfaceUp.at(peer.dutIfName));
    }
  }

  std::map<std::string, thrift::KeyVals> byArea;
  for (const auto& update : updates) {
    if (update.value) {
      byArea[update.key.area].emplace(update.key.key, *update.value);
    }
  }
  for (auto& [_, peer] : peers_) {
    const auto it = byArea.find(peer.area);
    if (it != byArea.end()) {
      peer.synthetic->publishKeyVals(peer.area, it->second);
    }
  }
  topology_ = std::move(result.topology);
}

void
OpenrE2eLab::setLinkMetric(
    const std::string& link, const std::string& endpoint, std::int32_t metric) {
  impl_->mutateTopology(SetLinkMetric{link, endpoint, metric});
}

void
OpenrE2eLab::setLinkOverload(
    const std::string& link, const std::string& endpoint, bool overloaded) {
  impl_->mutateTopology(SetLinkOverload{link, endpoint, overloaded});
}

void
OpenrE2eLab::setNodeOverload(const std::string& node, bool overloaded) {
  impl_->mutateTopology(SetNodeOverload{node, overloaded});
}

void
OpenrE2eLab::setLinkState(const std::string& link, bool isUp) {
  impl_->mutateTopology(SetLinkState{link, isUp});
}

void
OpenrE2eLab::setPeerState(const std::string& node, bool isUp) {
  impl_->setPeerState(node, isUp);
}

void
OpenrE2eLab::setLinkUp(const std::string& peer, bool isUp) {
  impl_->setLinkUp(peer, isUp);
}

void
OpenrE2eLab::setPartition(
    const std::vector<std::string>& links, bool isPartitioned) {
  impl_->mutateTopology(SetPartition{links, isPartitioned});
}

void
OpenrE2eLab::advertisePrefix(const std::string& node, const std::string& cidr) {
  impl_->advertisePrefix(node, cidr, {});
}

void
OpenrE2eLab::advertisePrefix(
    const std::string& node, const std::string& cidr, PrefixOptions options) {
  impl_->advertisePrefix(node, cidr, std::move(options));
}

void
OpenrE2eLab::withdrawPrefix(const std::string& node, const std::string& cidr) {
  impl_->withdrawPrefix(node, cidr, {});
}

void
OpenrE2eLab::withdrawPrefix(
    const std::string& node,
    const std::string& cidr,
    const PrefixOptions& options) {
  impl_->withdrawPrefix(node, cidr, options);
}

std::shared_ptr<EventBaseProcessingPause>
OpenrE2eLab::Impl::holdControlPublicationReaderForTest(
    std::chrono::milliseconds timeout) {
  requireStarted();
  return graph_->holdControlPublicationReaderForTest(timeout);
}

std::shared_ptr<EventBaseProcessingPause>
OpenrE2eLab::holdControlPublicationReaderForTest(
    std::chrono::milliseconds timeout) {
  return impl_->holdControlPublicationReaderForTest(timeout);
}

} // namespace openr::e2e
