/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <chrono>
#include <condition_variable>
#include <list>
#include <mutex>

#include <folly/io/async/EventBase.h>

#include <openr/nl/NetlinkProtocolSocket.h>

namespace openr::fbnl {

/**
 * Utility functions for creating objects in tests
 */
namespace utils {

fbnl::Link createLink(
    const int ifIndex,
    const std::string& ifName,
    bool isUp = true,
    bool isLoopback = false);

fbnl::IfAddress createIfAddress(
    const int ifIndex, const std::string& addrMask, const bool isValid = false);

fbnl::Neighbor createNeighbor(
    const int ifIndex,
    const int state,
    const bool deleted = false,
    const folly::IPAddress& dest = folly::IPAddress{"fc00:cafe:3::3"},
    const folly::MacAddress& linkAddress = folly::MacAddress{
        "aa:bb:cc:dd:ee:ff"});

} // namespace utils

/**
 * Defines a fake implementation for netlink protocol socket. Instead of writing
 * state to Linux kernel, the API calls made here instead read/write into the
 * state maintained in memory. There are also specialized APIs to update the
 * state.
 *
 * This class facilitates testing of application logic with unit-tests.
 */
class MockNetlinkProtocolSocket : public NetlinkProtocolSocket {
 public:
  explicit MockNetlinkProtocolSocket(folly::EventBase* evb);
  MockNetlinkProtocolSocket(
      folly::EventBase* evb,
      messaging::ReplicateQueue<NetlinkEvent>& netlinkEventsQueue);

  /**
   * API to create links for testing purposes
   */
  folly::SemiFuture<int> addLink(const fbnl::Link& link);

  /**
   * API to create neighbors for testing purposes
   */
  folly::SemiFuture<int> addNeighbor(const fbnl::Neighbor& nbr);

  /**
   * Overrides API of NetlinkProtocolSocket for testing
   */
  folly::SemiFuture<int> addRoute(const fbnl::Route& route) override;
  folly::SemiFuture<int> deleteRoute(const fbnl::Route& route) override;
  folly::SemiFuture<folly::Expected<std::vector<fbnl::Route>, int>> getRoutes(
      const fbnl::Route& filter) override;

  folly::SemiFuture<int> addIfAddress(const fbnl::IfAddress&) override;
  folly::SemiFuture<int> deleteIfAddress(const fbnl::IfAddress&) override;
  folly::SemiFuture<folly::Expected<std::vector<fbnl::IfAddress>, int>>
  getAllIfAddresses() override;

  folly::SemiFuture<folly::Expected<std::vector<fbnl::Link>, int>> getAllLinks()
      override;

  void failLinkDumps();
  bool awaitLinkDumpFailure(std::chrono::milliseconds timeout);
  void restoreLinkDumpsWithAddressReplacement(
      int ifIndex,
      const std::string& oldAddress,
      const std::string& newAddress);

  folly::SemiFuture<folly::Expected<std::vector<fbnl::Neighbor>, int>>
  getAllNeighbors() override;

  /*
   * API to manipulate netlinkEvents queue
   */
  messaging::RQueue<fbnl::NetlinkEvent>
  getReader() {
    return netlinkEventsQueue_.getReader();
  }

  void
  openQueue() {
    netlinkEventsQueue_.open();
  }

  void
  closeQueue() {
    netlinkEventsQueue_.close();
  }

 protected:
  void
  init() override {
    // empty
  }

 private:
  std::mutex stateMutex_;
  std::condition_variable linkDumpCv_;
  bool failLinkDumps_{false};
  bool observedLinkDumpFailure_{false};

  /*
   * map<ifIndex -> Link>
   * NOTE: using map for ordered entries
   */
  std::map<int, fbnl::Link> links_;

  /*
   * map<ifIndex -> list<IfAddress>>
   * NOTE: using map for ordered entries
   */
  std::map<int, std::list<fbnl::IfAddress>> ifAddrs_;

  /*
   * map<ifIndex -> list<Neighbor>>
   * NOTE: using map for ordered entries
   */
  std::map<int, fbnl::Neighbor> nbrs_;

  /*
   * map<protocolId -> map<prefix/label, Route>
   * NOTE: using map for ordered entries
   */
  std::unordered_map<uint8_t, std::map<folly::CIDRNetwork, fbnl::Route>>
      unicastRoutes_;
  std::unordered_map<uint8_t, std::map<uint32_t, fbnl::Route>> mplsRoutes_;

  // queue to publish LINK/ADDR updates
  messaging::ReplicateQueue<NetlinkEvent> netlinkEventsQueue_;

  // Reference to the active queue (either member or external)
  messaging::ReplicateQueue<NetlinkEvent>& activeQueue_;
};

} // namespace openr::fbnl
