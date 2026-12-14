/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <openr/tests/mocks/MockNetlinkProtocolSocket.h>

#include <algorithm>
#include <cerrno>
#include <stdexcept>

#include <net/if.h>

#include <fb303/ServiceData.h>

namespace fb303 = facebook::fb303;

namespace openr::fbnl {

namespace utils {

fbnl::Link
createLink(
    const int ifIndex, const std::string& ifName, bool isUp, bool isLoopback) {
  fbnl::LinkBuilder builder;
  builder.setIfIndex(ifIndex);
  builder.setLinkName(ifName);
  if (isUp) {
    builder.setFlags(IFF_RUNNING);
  }
  if (isLoopback) {
    builder.setFlags(IFF_LOOPBACK);
  }
  return builder.build();
}

fbnl::IfAddress
createIfAddress(
    const int ifIndex, const std::string& addrMask, const bool isValid) {
  const auto network = folly::IPAddress::createNetwork(addrMask, -1, false);
  fbnl::IfAddressBuilder builder;
  builder.setIfIndex(ifIndex);
  builder.setPrefix(network);
  if (network.first.isLoopback()) {
    builder.setScope(RT_SCOPE_HOST);
  } else if (network.first.isLinkLocal()) {
    builder.setScope(RT_SCOPE_LINK);
  } else {
    builder.setScope(RT_SCOPE_UNIVERSE);
  }
  builder.setValid(isValid);
  return builder.build();
}

fbnl::Neighbor
createNeighbor(
    const int ifIndex,
    const int state,
    const bool deleted,
    const folly::IPAddress& dest,
    const folly::MacAddress& linkAddress) {
  fbnl::NeighborBuilder builder;
  builder.setIfIndex(ifIndex);
  builder.setState(state, deleted);
  builder.setDestination(dest);
  builder.setLinkAddress(linkAddress);
  return builder.build();
}

} // namespace utils

MockNetlinkProtocolSocket::MockNetlinkProtocolSocket(folly::EventBase* evb)
    : NetlinkProtocolSocket(evb, netlinkEventsQueue_),
      activeQueue_(netlinkEventsQueue_) {
  // Initialize stats
  fb303::fbData->addStatExportType("nlmock.add_route", fb303::SUM);
  fb303::fbData->addStatExportType("nlmock.delete_route", fb303::SUM);
}

MockNetlinkProtocolSocket::MockNetlinkProtocolSocket(
    folly::EventBase* evb,
    messaging::ReplicateQueue<NetlinkEvent>& netlinkEventsQueue)
    : NetlinkProtocolSocket(evb, netlinkEventsQueue),
      activeQueue_(netlinkEventsQueue) {
  // Initialize stats
  fb303::fbData->addStatExportType("nlmock.add_route", fb303::SUM);
  fb303::fbData->addStatExportType("nlmock.delete_route", fb303::SUM);
}

folly::SemiFuture<int>
MockNetlinkProtocolSocket::addRoute(const fbnl::Route& route) {
  fb303::fbData->addStatValue("nlmock.add_route", 1, fb303::SUM);
  // Blindly replace existing route
  const auto proto = route.getProtocolId();
  if (route.getFamily() == AF_MPLS) {
    mplsRoutes_[proto][route.getMplsLabel().value()] = route;
  } else {
    unicastRoutes_[proto][route.getDestination()] = route;
  }
  return folly::SemiFuture<int>(0);
}

folly::SemiFuture<int>
MockNetlinkProtocolSocket::deleteRoute(const fbnl::Route& route) {
  fb303::fbData->addStatValue("nlmock.delete_route", 1, fb303::SUM);
  // Count number of elements erased
  int cnt{0};
  const auto proto = route.getProtocolId();
  if (route.getFamily() == AF_MPLS) {
    cnt = mplsRoutes_[proto].erase(route.getMplsLabel().value());
  } else {
    cnt = unicastRoutes_[proto].erase(route.getDestination());
  }
  // Return 0 on success else ESRCH (no such process) error code
  return folly::SemiFuture<int>(cnt ? 0 : ESRCH);
}

folly::SemiFuture<folly::Expected<std::vector<fbnl::Route>, int>>
MockNetlinkProtocolSocket::getRoutes(const fbnl::Route& filter) {
  const auto filterFamily = filter.getFamily();
  const auto filterProto = filter.getProtocolId();
  const auto filterType = filter.getType();

  std::vector<fbnl::Route> result;
  auto applyFilter = [&](const fbnl::Route& route) {
    // Filter on protocol
    if (filterProto && filterProto != route.getProtocolId()) {
      return;
    }

    // Filter on AFI
    if (filterFamily && filterFamily != route.getFamily()) {
      return;
    }

    // Filter on type
    if (filterType && filterType != route.getType()) {
      return;
    }

    result.emplace_back(route);
  };

  // Loop through mpls routes
  for (auto& [protoId, routes] : mplsRoutes_) {
    for (auto& [_, route] : routes) {
      applyFilter(route);
    }
  }

  // Loop through unicast routes
  for (auto& [protoId, routes] : unicastRoutes_) {
    for (auto& [_, route] : routes) {
      applyFilter(route);
    }
  }

  return result;
}

folly::SemiFuture<int>
MockNetlinkProtocolSocket::addIfAddress(const fbnl::IfAddress& addr) {
  {
    std::lock_guard<std::mutex> guard(stateMutex_);
    // Search for addr list of interface index (it must exists)
    auto it = ifAddrs_.find(addr.getIfIndex());
    if (it == ifAddrs_.end() || !addr.getPrefix().has_value()) {
      return folly::SemiFuture<int>(-ENXIO); // No such device or address
    }

    // Find if existing. Return EEXIST
    for (auto addrIt = it->second.begin(); addrIt != it->second.end();
         ++addrIt) {
      if (addrIt->getPrefix() == addr.getPrefix()) {
        return folly::SemiFuture<int>(-EEXIST);
      }
    }

    // Non existing address. Add
    it->second.emplace_back(addr); // Add
  }

  // Publish update via queue
  activeQueue_.push(addr);
  return folly::SemiFuture<int>(0);
}

folly::SemiFuture<int>
MockNetlinkProtocolSocket::deleteIfAddress(const fbnl::IfAddress& addr) {
  {
    std::lock_guard<std::mutex> guard(stateMutex_);
    // Search for addr list of interface index (it must exists)
    auto it = ifAddrs_.find(addr.getIfIndex());
    if (it == ifAddrs_.end() || !addr.getPrefix().has_value()) {
      return folly::SemiFuture<int>(-ENXIO); // No such device or address
    }

    // Find & delete
    bool removed = false;
    for (auto addrIt = it->second.begin(); addrIt != it->second.end();
         ++addrIt) {
      if (addrIt->getPrefix() == addr.getPrefix()) {
        it->second.erase(addrIt);
        removed = true;
        break;
      }
    }

    if (!removed) {
      return folly::SemiFuture<int>(-EADDRNOTAVAIL);
    }
  }

  // Publish update via queue
  activeQueue_.push(addr);
  return folly::SemiFuture<int>(0);
}

folly::SemiFuture<folly::Expected<std::vector<fbnl::IfAddress>, int>>
MockNetlinkProtocolSocket::getAllIfAddresses() {
  std::vector<fbnl::IfAddress> addrs;
  std::lock_guard<std::mutex> guard(stateMutex_);
  for (auto& [_, addrs_] : ifAddrs_) {
    addrs.insert(addrs.end(), addrs_.begin(), addrs_.end());
  }
  return addrs;
}

folly::SemiFuture<int>
MockNetlinkProtocolSocket::addLink(const fbnl::Link& link) {
  {
    std::lock_guard<std::mutex> guard(stateMutex_);
    // Add or update link
    links_[link.getIfIndex()] = link;

    // Create entry in ifAddr_ for link if doesn't exists
    ifAddrs_.emplace(link.getIfIndex(), std::list<fbnl::IfAddress>());
  }

  // Publish update via queue
  activeQueue_.push(link);

  return folly::SemiFuture<int>(0);
}

folly::SemiFuture<folly::Expected<std::vector<fbnl::Link>, int>>
MockNetlinkProtocolSocket::getAllLinks() {
  std::vector<fbnl::Link> links;
  std::lock_guard<std::mutex> guard(stateMutex_);
  if (failLinkDumps_) {
    observedLinkDumpFailure_ = true;
    linkDumpCv_.notify_all();
    return folly::Expected<std::vector<fbnl::Link>, int>{
        folly::makeUnexpected(-EIO)};
  }
  links.reserve(links_.size());
  for (auto& [_, link] : links_) {
    links.emplace_back(link);
  }
  return links;
}

void
MockNetlinkProtocolSocket::failLinkDumps() {
  const std::lock_guard lock(stateMutex_);
  failLinkDumps_ = true;
  observedLinkDumpFailure_ = false;
}

bool
MockNetlinkProtocolSocket::awaitLinkDumpFailure(
    std::chrono::milliseconds timeout) {
  std::unique_lock lock(stateMutex_);
  return linkDumpCv_.wait_for(
      lock, timeout, [this] { return observedLinkDumpFailure_; });
}

void
MockNetlinkProtocolSocket::restoreLinkDumpsWithAddressReplacement(
    int ifIndex, const std::string& oldAddress, const std::string& newAddress) {
  const auto old =
      utils::createIfAddress(ifIndex, oldAddress, /*isValid=*/true);
  auto replacement =
      utils::createIfAddress(ifIndex, newAddress, /*isValid=*/true);
  const std::lock_guard lock(stateMutex_);
  if (!failLinkDumps_) {
    throw std::logic_error("Link dumps are not failing");
  }
  auto& addresses = ifAddrs_.at(ifIndex);
  const auto found = std::ranges::find_if(addresses, [&](const auto& address) {
    return address.getPrefix() == old.getPrefix();
  });
  if (found == addresses.end()) {
    throw std::logic_error("Address is absent from the mock Netlink dump");
  }
  *found = std::move(replacement);
  failLinkDumps_ = false;
}

folly::SemiFuture<int>
MockNetlinkProtocolSocket::addNeighbor(const fbnl::Neighbor& nbr) {
  {
    std::lock_guard<std::mutex> guard(stateMutex_);
    // Add or update neighbor
    nbrs_.insert_or_assign(nbr.getIfIndex(), nbr);

    // Create entry in ifAddr_ for nbr if doesn't exists
    ifAddrs_.emplace(nbr.getIfIndex(), std::list<fbnl::IfAddress>());
  }

  // Publish update via queue
  activeQueue_.push(nbr);

  return folly::SemiFuture<int>(0);
}

folly::SemiFuture<folly::Expected<std::vector<fbnl::Neighbor>, int>>
MockNetlinkProtocolSocket::getAllNeighbors() {
  std::vector<fbnl::Neighbor> neighbors;
  std::lock_guard<std::mutex> guard(stateMutex_);
  neighbors.reserve(nbrs_.size());
  for (auto& [_, neighbor] : nbrs_) {
    neighbors.emplace_back(neighbor);
  }
  return neighbors;
}

} // namespace openr::fbnl
