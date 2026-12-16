/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <fb303/ServiceData.h>
#include <folly/IPAddress.h>
#include <folly/MacAddress.h>
#include <folly/Subprocess.h>
#include <folly/container/F14Map.h>
#include <folly/io/async/EventBase.h>
#include <folly/logging/xlog.h>
#include <folly/system/Shell.h>
#include <folly/testing/TestUtils.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <openr/common/Util.h>
#include <openr/if/gen-cpp2/Network_types.h>
#include <openr/if/gen-cpp2/Platform_constants.h>
#include <openr/nl/NetlinkProtocolSocket.h>

extern "C" {
#include <linux/fib_rules.h>
#include <linux/rtnetlink.h>
#include <net/if.h>
#include <sys/socket.h>
}

DEFINE_bool(
    enable_ipv6_rr_semantics, false, "Enable ipv6 route replace semantics");

using namespace openr;
using namespace openr::fbnl;
using namespace folly::literals::shell_literals;

namespace {
const std::chrono::milliseconds kProcTimeout{500};
const std::string kVethKind{"veth"};
const std::string kVethNameX("vethTestX");
const std::string kVethNameY("vethTestY");
const uint32_t kVethGroup = 99; // Link group
const uint8_t kRouteProtoId = 99; // Open/R protocolId
const uint8_t kBgpProtoId = 253; // BGP protocolId
const std::map<int16_t, int16_t> protoIdToPriority =
    thrift::Platform_constants::protocolIdtoPriority();
const uint32_t kRouteTableId = 99; // RouteTable ID
} // namespace

folly::CIDRNetwork ipPrefix1 = folly::IPAddress::createNetwork("5501::/64");
folly::CIDRNetwork ipPrefix2 = folly::IPAddress::createNetwork("5502::/64");
folly::CIDRNetwork ipPrefix3 = folly::IPAddress::createNetwork("5503::/64");
folly::CIDRNetwork ipPrefix4 = folly::IPAddress::createNetwork("5504::/64");
folly::CIDRNetwork ipPrefix5 = folly::IPAddress::createNetwork("5505::/64");

folly::IPAddress ipAddrX1V6{"fe80::101"};
folly::IPAddress ipAddrY1V6{"fe80::201"};
folly::IPAddress ipAddrY2V6{"fe80::202"};

/*
 * TODO: Fix the subnet of vethX and vethY for v4 & v6 both. Make it easier
 * to get local interface address or remote interface address
 */
folly::IPAddress ipAddrX1V4{"172.10.10.10"};
folly::IPAddress ipAddrX1V4Peer{"172.10.10.11"};
folly::IPAddress ipAddrY1V4{"172.10.11.10"};
folly::IPAddress ipAddrY1V4Peer{"172.10.11.11"};
folly::IPAddress ipAddrY2V4{"172.10.11.20"};
folly::IPAddress ipAddrY2V4Peer{"172.10.11.21"};
const folly::MacAddress kLinkAddr1("01:02:03:04:05:06");
const folly::MacAddress kLinkAddr2("01:02:03:04:05:07");

std::vector<int32_t> outLabel1{500};
std::vector<int32_t> outLabel2{500, 501};
std::vector<int32_t> outLabel3{502, 503, 504};
std::vector<int32_t> outLabel4{505, 506, 507, 508};
std::vector<int32_t> outLabel5{509};
std::vector<int32_t> outLabel6{609, 610, 611, 612};
uint32_t swapLabel{500};
uint32_t swapLabel1{501};

uint32_t inLabel1{110};
uint32_t inLabel2{120};
uint32_t inLabel3{130};
uint32_t inLabel4{140};
uint32_t inLabel5{141};

int64_t
getErrorCount() {
  return facebook::fb303::fbData->getCounters()["netlink.requests.error.sum"];
}

int64_t
getAckCount() {
  return facebook::fb303::fbData->getCounters()["netlink.requests.success.sum"];
}

void
printCounters() {
  LOG(INFO) << "Printing counters ";
  for (auto const& [key, value] : facebook::fb303::fbData->getCounters()) {
    LOG(INFO) << "  " << key << " : " << value;
  }
}

class NlMessageFixture : public ::testing::Test {
 public:
  NlMessageFixture() = default;
  ~NlMessageFixture() override = default;

  void
  SetUp() override {
    // Clear fb303 counters
    facebook::fb303::fbData->resetAllData();

    if (getuid()) {
      SKIP() << "Must run this test as root";
    }

    // cleanup old interfaces in any
    auto cmd = "ip link del {} 2>/dev/null"_shellify(kVethNameX.c_str());
    folly::Subprocess proc(std::move(cmd));
    // Ignore result
    proc.wait();

    // add veth interface pair
    addIntfPair(kVethNameX, kVethNameY);

    // add addresses for interfaces
    addAddress(kVethNameX, ipAddrX1V6.str(), 64);
    addAddress(kVethNameX, ipAddrX1V4.str(), 31);

    addAddress(kVethNameY, ipAddrY1V6.str(), 64);
    addAddress(kVethNameY, ipAddrY1V4.str(), 31);
    addAddress(kVethNameY, ipAddrY2V6.str(), 64);
    addAddress(kVethNameY, ipAddrY2V4.str(), 31);

    // set interface status to up
    bringUpIntf(kVethNameX);
    bringUpIntf(kVethNameY);

    // netlink protocol socket
    nlSock = std::make_unique<NetlinkProtocolSocket>(
        &evb, netlinkEventsQ, FLAGS_enable_ipv6_rr_semantics);

    // start event thread
    eventThread = std::thread([&]() { evb.loopForever(); });
    evb.waitUntilRunning();

    // find ifIndexX and ifIndexY
    auto links = nlSock->getAllLinks().get().value();
    for (const auto& link : links) {
      if (link.getLinkName() == kVethNameX) {
        ifIndexX = link.getIfIndex();
      }
      if (link.getLinkName() == kVethNameY) {
        ifIndexY = link.getIfIndex();
      }
      if (link.getLinkName() == "lo") {
        ifIndexLo = link.getIfIndex();
      }
    }
    ASSERT_NE(ifIndexX, 0);
    ASSERT_NE(ifIndexY, 0);
    ASSERT_NE(ifIndexLo, 0);
  }

  void
  TearDown() override {
    if (getuid()) {
      // Nothing to cleanup if not-root
      return;
    }

    // cleanup virtual interfaces
    deleteIntfPair(kVethNameX.c_str());

    // messaging::queue closing
    netlinkEventsQ.close();

    evb.terminateLoopSoon();
    eventThread.join();

    // print netlink counters
    printCounters();
  }

  void
  addIntfPair(const std::string& ifNameA, const std::string& ifNameB) {
    auto cmd =
        "ip link add {} group {} type veth peer name {} group {}"_shellify(
            ifNameA.c_str(), kVethGroup, ifNameB.c_str(), kVethGroup);
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  void
  deleteIntfPair(const std::string& ifNameA) {
    auto cmd = "ip link delete {}"_shellify(ifNameA.c_str());
    folly::Subprocess proc(std::move(cmd));
    // Ignore result
    proc.wait();
  }

  void
  addV6NeighborEntry(
      const std::string& ifName,
      const folly::IPAddress& nextHopIp,
      const folly::MacAddress& linkAddr) {
    XLOGF(
        DBG1,
        "Adding IPV6 neighbor entry for ip address: {}, mac address: {}",
        nextHopIp.str(),
        linkAddr.toString());
    auto cmd = "ip -6 neigh add {} lladdr {} nud reachable dev {}"_shellify(
        nextHopIp.str().c_str(), linkAddr.toString().c_str(), ifName.c_str());
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  void
  deleteV6NeighborEntry(
      const std::string& ifName,
      const folly::IPAddress& nextHopIp,
      const folly::MacAddress& linkAddr) {
    XLOGF(
        DBG1,
        "Deleting IPV6 neighbor entry for ip address: {}, mac address: {}",
        nextHopIp.str(),
        linkAddr.toString());
    auto cmd = "ip -6 neigh del {} lladdr {} nud reachable dev {}"_shellify(
        nextHopIp.str().c_str(), linkAddr.toString().c_str(), ifName.c_str());
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  void
  addV4NeighborEntry(
      const std::string& ifName,
      const folly::IPAddress& nextHopIp,
      const folly::MacAddress& linkAddr) {
    XLOGF(
        DBG1,
        "Adding ARP entry for ip address: {}, mac address: {}",
        nextHopIp.str(),
        linkAddr.toString());
    auto cmd = "ip neigh add {} lladdr {} nud reachable dev {}"_shellify(
        nextHopIp.str().c_str(), linkAddr.toString().c_str(), ifName.c_str());
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  void
  deleteV4NeighborEntry(
      const std::string& ifName,
      const folly::IPAddress& nextHopIp,
      const folly::MacAddress& linkAddr) {
    XLOGF(
        DBG1,
        "Deleting ARP entry for ip address: {}, mac address: {}",
        nextHopIp.str(),
        linkAddr.toString());
    auto cmd = "ip neigh del {} lladdr {} nud reachable dev {}"_shellify(
        nextHopIp.str().c_str(), linkAddr.toString().c_str(), ifName.c_str());
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  // Check if route is present in routes obtained from kernel
  bool
  checkRouteInKernelRoutes(
      const std::vector<Route>& kernelRoutes, const Route& route) {
    LOG_FN_EXECUTION_TIME;
    for (auto& kernelRoute : kernelRoutes) {
      if (route == kernelRoute) {
        return true;
      }
    }
    return false;
  }

  // find count of routes present in the kernel routes
  int
  findRoutesInKernelRoutes(
      const std::vector<Route>& kernelRoutes,
      const std::vector<Route>& routes) {
    LOG_FN_EXECUTION_TIME;
    folly::F14FastMap<std::tuple<uint8_t, uint8_t, uint32_t>, Route> mplsRoutes;
    folly::F14FastMap<std::tuple<uint8_t, uint8_t, folly::CIDRNetwork>, Route>
        unicastRoutes;

    // Build map for efficient search
    for (auto const& route : kernelRoutes) {
      if (route.getFamily() == AF_MPLS) {
        mplsRoutes.emplace(
            std::make_tuple(
                route.getRouteTable(),
                route.getProtocolId(),
                route.getMplsLabel().value()),
            route);
      } else {
        unicastRoutes.emplace(
            std::make_tuple(
                route.getRouteTable(),
                route.getProtocolId(),
                route.getDestination()),
            route);
      }
    }

    int routeCount{0};
    for (auto const& route : routes) {
      std::optional<Route> maybeRoute;
      if (route.getFamily() == AF_MPLS) {
        auto it = mplsRoutes.find(
            std::make_tuple(
                route.getRouteTable(),
                route.getProtocolId(),
                route.getMplsLabel().value()));
        if (it != mplsRoutes.end()) {
          maybeRoute = it->second;
        }
      } else {
        auto it = unicastRoutes.find(
            std::make_tuple(
                route.getRouteTable(),
                route.getProtocolId(),
                route.getDestination()));
        if (it != unicastRoutes.end()) {
          maybeRoute = it->second;
        }
      }
      if (maybeRoute.has_value() && route == maybeRoute.value()) {
        routeCount++;
      }
    }
    return routeCount;
  }

  // Check if if address is present in addresses obtained from kernel
  bool
  checkAddressInKernelAddresses(
      const std::vector<IfAddress>& kernelAddresses, const IfAddress& addr) {
    for (auto& kernelAddr : kernelAddresses) {
      if (addr == kernelAddr) {
        return true;
      }
    }
    return false;
  }

  // find count of addresses present in the kernel addresses
  int
  findAddressesInKernelAddresses(
      const std::vector<IfAddress>& kernelAddresses,
      const std::vector<IfAddress>& addresses) {
    int addrCount{0};
    for (auto& addr : addresses) {
      addrCount += checkAddressInKernelAddresses(kernelAddresses, addr) ? 1 : 0;
    }
    return addrCount;
  }

 private:
  folly::EventBase evb;
  std::thread eventThread;

 protected:
  static void
  bringUpIntf(const std::string& ifName) {
    auto cmd = "ip link set dev {} up"_shellify(ifName.c_str());
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  static void
  bringDownIntf(const std::string& ifName) {
    auto cmd = "ip link set dev {} down"_shellify(ifName.c_str());
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  void
  addAddress(
      const std::string& ifName, const std::string& address, size_t mask) {
    auto cmd = fmt::format("ip addr add {}/{} dev {}", address, mask, ifName);
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  void
  deleteAddress(
      const std::string& ifName, const std::string& address, size_t mask) {
    auto cmd = fmt::format("ip addr del {}/{} dev {}", address, mask, ifName);
    folly::Subprocess proc(std::move(cmd));
    EXPECT_EQ(0, proc.wait().exitStatus());
  }

  NextHop
  buildNextHop(
      std::optional<std::vector<int32_t>> pushLabels,
      std::optional<uint32_t> swapLabelOpt,
      std::optional<thrift::MplsActionCode> action,
      std::optional<folly::IPAddress> gateway,
      std::optional<int> ifIndex,
      std::optional<uint8_t> weight = std::nullopt) {
    NextHopBuilder nhBuilder;

    if (weight.has_value()) {
      nhBuilder.setWeight(weight.value());
    }
    if (pushLabels.has_value()) {
      nhBuilder.setPushLabels(pushLabels.value());
    }
    if (swapLabelOpt.has_value()) {
      nhBuilder.setSwapLabel(swapLabelOpt.value());
    }
    if (action.has_value()) {
      nhBuilder.setLabelAction(action.value());
    }
    if (gateway.has_value()) {
      nhBuilder.setGateway(gateway.value());
    }
    if (ifIndex.has_value()) {
      nhBuilder.setIfIndex(ifIndex.value());
    }
    return nhBuilder.build();
  }

  Route
  buildNullRoute(int protocolId, const folly::CIDRNetwork& dest) {
    RouteBuilder rtBuilder;
    auto route = rtBuilder.setDestination(dest)
                     .setProtocolId(protocolId)
                     .setType(RTN_BLACKHOLE);
    return rtBuilder.build();
  }

  Route
  buildRoute(
      int protocolId,
      const std::optional<folly::CIDRNetwork>& dest,
      std::optional<uint32_t> mplsLabel,
      const std::optional<std::vector<NextHop>>& nexthops) {
    RouteBuilder rtBuilder;

    rtBuilder.setProtocolId(protocolId);
    if (dest.has_value()) {
      rtBuilder.setDestination(dest.value());

      // Priority only for IPv4 and IPv6 routes
      CHECK_NE(0, protoIdToPriority.count(protocolId));
      rtBuilder.setPriority(protoIdToPriority.at(protocolId));
    }
    if (mplsLabel.has_value()) {
      rtBuilder.setMplsLabel(mplsLabel.value());
    }
    if (nexthops.has_value()) {
      for (const auto& nh : nexthops.value()) {
        rtBuilder.addNextHop(nh);
      }
    }
    rtBuilder.setFlags(0);
    rtBuilder.setValid(true);
    return rtBuilder.build();
  }

  std::vector<Route>
  buildV4RouteDb(uint32_t count) {
    std::vector<Route> routes;
    std::vector<NextHop> paths;
    paths.push_back(buildNextHop(
        outLabel4,
        std::nullopt,
        thrift::MplsActionCode::PUSH,
        ipAddrY1V4,
        ifIndexY,
        1));
    paths.push_back(buildNextHop(
        outLabel5,
        std::nullopt,
        thrift::MplsActionCode::PUSH,
        ipAddrY1V4,
        ifIndexY,
        1));
    paths.push_back(buildNextHop(
        outLabel6,
        std::nullopt,
        thrift::MplsActionCode::PUSH,
        ipAddrY1V4,
        ifIndexY,
        1));

    struct v4Addr addr4{};
    for (uint32_t i = 0; i < count; i++) {
      addr4.u32_addr = 0x000000A0 + i;
      folly::IPAddress ipAddress = folly::IPAddress::fromBinary(
          folly::ByteRange(
              static_cast<const unsigned char*>(&addr4.u8_addr[0]), 4));
      folly::CIDRNetwork prefix = std::make_pair(ipAddress, 30);
      routes.emplace_back(
          buildRoute(kRouteProtoId, prefix, std::nullopt, paths));
    }
    return routes;
  }

  std::vector<Route>
  buildV6RouteDb(uint32_t count) {
    std::vector<Route> routes;
    std::vector<NextHop> paths;
    // create mix of next hops, including without label
    paths.push_back(buildNextHop(
        outLabel1,
        std::nullopt,
        thrift::MplsActionCode::PUSH,
        ipAddrY1V6,
        ifIndexX,
        1));
    paths.push_back(buildNextHop(
        outLabel2,
        std::nullopt,
        thrift::MplsActionCode::PUSH,
        ipAddrY1V6,
        ifIndexX,
        1));
    paths.push_back(buildNextHop(
        std::nullopt, std::nullopt, std::nullopt, ipAddrY1V6, ifIndexX, 1));
    paths.push_back(buildNextHop(
        outLabel4,
        std::nullopt,
        thrift::MplsActionCode::PUSH,
        ipAddrY1V6,
        ifIndexX,
        1));
    struct v6Addr addr6{{{0}}};
    for (uint32_t i = 0; i < count; i++) {
      addr6.u32_addr[0] = htonl(0x50210000 + i);
      folly::IPAddress ipAddress = folly::IPAddress::fromBinary(
          folly::ByteRange(
              static_cast<const unsigned char*>(&addr6.u8_addr[0]), 16));
      folly::CIDRNetwork prefix = std::make_pair(ipAddress, 64);
      routes.emplace_back(
          buildRoute(kRouteProtoId, prefix, std::nullopt, paths));
    }
    return routes;
  }

  // ifindex of vethTestX and vethTextY
  uint32_t ifIndexX{0};
  uint32_t ifIndexY{0};
  uint32_t ifIndexLo{0};

  struct v6Addr {
    union {
      uint8_t u8_addr[16];
      uint32_t u32_addr[4];
    };
  };

  struct v4Addr {
    union {
      uint8_t u8_addr[4];
      uint32_t u32_addr;
    };
  };
  // netlink message socket
  std::unique_ptr<NetlinkProtocolSocket> nlSock{nullptr};
  messaging::ReplicateQueue<NetlinkEvent> netlinkEventsQ;
};

TEST(NetlinkRouteMessage, EncodeLabel) {
  std::vector<std::pair<uint32_t, uint32_t>> labels;
  labels.emplace_back(0x0, 0 | 0x100);
  labels.emplace_back(0x1, 0x1000 | 0x100);
  labels.emplace_back(0xF, 0xF000 | 0x100);
  labels.emplace_back(0xFF, 0xFF000 | 0x100);
  labels.emplace_back(0xFFF, 0xFFF000 | 0x100);
  labels.emplace_back(0xFFFF, 0xFFFF000 | 0x100);
  labels.emplace_back(0x8000, 0x8000000 | 0x100);
  labels.emplace_back(0x80000, 0x80000000 | 0x100);
  labels.emplace_back(0x100000, 0x100);
  labels.emplace_back(0x1F0000, 0x100);

  for (const auto& x : labels) {
    EXPECT_EQ(x.second, ntohl(NetlinkRouteMessage::encodeLabel(x.first, true)));
  }
}

/**
 * This test construct and destroy netlink socket without event base being
 * looped ever.
 */
TEST(NetlinkProtocolSocket, NoEvbLooping) {
  folly::EventBase evb;
  messaging::ReplicateQueue<NetlinkEvent> netlinkEventsQ;
  auto nlSock = std::make_unique<NetlinkProtocolSocket>(&evb, netlinkEventsQ);
  nlSock.reset();
}

/**
 * This test intends to test the delayed looping of event-base. Request is
 * made before event loop is started. This will help ensuring that socket
 * initialization and message sent happens inside event loop in sequence even
 * though message is requested to be sent before.
 */
TEST(NetlinkProtocolSocket, DelayedEventBase) {
  folly::EventBase evb;
  messaging::ReplicateQueue<NetlinkEvent> netlinkEventsQ;

  // Create netlink protocol socket
  NetlinkProtocolSocket nlSock(&evb, netlinkEventsQ);

  /*
   * Get the request
   * NOTE: Eventbase is not started yet
   */
  auto links = nlSock.getAllLinks();

  // Start event thread
  std::thread evbThread([&]() { evb.loopForever(); });

  // Wait for links (SemiFuture) to get fulfilled
  EXPECT_NO_THROW(std::move(links).get().value());

  evb.terminateLoopSoon();
  evbThread.join();
}

/**
 * Test error conditions for get<> APIs of each netlink message type.
 * - Enqueue request, but don't pump the event-base
 * - Destroy the netlink-protocol socket class
 * - Observe error condition for -ESHUTDOWN
 */
TEST(NetlinkProtocolSocket, GetApiError) {
  // Create netlink protocol socket
  folly::EventBase evb;
  messaging::ReplicateQueue<NetlinkEvent> netlinkEventsQ;
  auto nlSock = std::make_unique<NetlinkProtocolSocket>(&evb, netlinkEventsQ);

  // Make requests
  auto addrs = nlSock->getAllIfAddresses();
  auto links = nlSock->getAllLinks();
  auto nbrs = nlSock->getAllNeighbors();
  auto routes = nlSock->getAllRoutes();

  // Destroy socket
  nlSock.reset();

  // Make sure the requests are fulfilled and have error code set
  ASSERT_TRUE(addrs.isReady());
  EXPECT_EQ(-ESHUTDOWN, std::move(addrs).get().error());

  ASSERT_TRUE(links.isReady());
  EXPECT_EQ(-ESHUTDOWN, std::move(links).get().error());

  ASSERT_TRUE(nbrs.isReady());
  EXPECT_EQ(-ESHUTDOWN, std::move(nbrs).get().error());

  ASSERT_TRUE(routes.isReady());
  EXPECT_EQ(-ESHUTDOWN, std::move(routes).get().error());
}

/**
 * Test safe destruction of socket and handling of pending requests
 */
TEST(NetlinkProtocolSocket, SafeDestruction) {
  auto evb = std::make_unique<folly::EventBase>();
  messaging::ReplicateQueue<NetlinkEvent> netlinkEventsQ;

  // Create netlink protocol socket
  auto nlSock =
      std::make_unique<NetlinkProtocolSocket>(evb.get(), netlinkEventsQ);

  /*
   * Add a request
   * NOTE: Eventbase is not running
   */
  auto linksSf = nlSock->getAllLinks();

  // Destruct netlink socket
  EXPECT_NO_THROW(nlSock.reset());

  // Request should be set to timedout
  ASSERT_TRUE(linksSf.isReady());
  EXPECT_NO_THROW(std::move(linksSf).get());

  // Reset event base and it shouldn't throw
  EXPECT_NO_THROW(evb.reset());
}

/*
 * Spawn RQueue of `NetlinkEvent` to verify:
 *  1) LINK_EVENT(DOWN) is populated through replicate queue;
 *  2) RQueue can receive updates from different interfaces;
 *  3) verify attributes: ifName/isUp/weight/ifIndex;
 */
TEST_F(NlMessageFixture, LinkEventPublication) {
  // Spawn RQueue to receive platformUpdate request
  auto netlinkEventsReader = netlinkEventsQ.getReader();

  auto waitForLinkEvents =
      [&](std::vector<std::tuple<std::string, bool, std::string, uint32_t>>
              expectedEvents) {
        auto startTime = std::chrono::steady_clock::now();
        while (!expectedEvents.empty()) {
          auto endTime = std::chrono::steady_clock::now();
          if (endTime - startTime > kProcTimeout) {
            std::string remaining;
            for (const auto& e : expectedEvents) {
              remaining += fmt::format(
                  "({}, {}, {}, {}), ",
                  std::get<0>(e),
                  std::get<1>(e),
                  std::get<2>(e),
                  std::get<3>(e));
            }
            ASSERT_TRUE(0) << fmt::format(
                "Timeout waiting for link events. Remaining: {}. Time limit: "
                "{}",
                remaining,
                kProcTimeout.count());
          }
          auto req = netlinkEventsReader.get();
          ASSERT_TRUE(req.hasValue());
          if (auto* link = std::get_if<Link>(&req.value())) {
            // Check if this event matches any expected event
            for (auto it = expectedEvents.begin(); it != expectedEvents.end();
                 ++it) {
              if (link->getLinkName() == std::get<0>(*it) &&
                  link->isUp() == std::get<1>(*it) &&
                  link->getLinkKind().value_or("") == std::get<2>(*it) &&
                  link->getLinkGroup().value_or(0) == std::get<3>(*it)) {
                expectedEvents.erase(it);
                break;
              }
            }
          }
          std::this_thread::yield();
        }
      };

  {
    XLOGF(
        DBG1, "Bring link DOWN for interfaces: {}, {}", kVethNameX, kVethNameY);
    // bring DOWN link to trigger link DOWN event
    bringDownIntf(kVethNameX);
    bringDownIntf(kVethNameY);

    waitForLinkEvents({
        {kVethNameX, false, kVethKind, kVethGroup},
        {kVethNameY, false, kVethKind, kVethGroup},
    });
  }

  {
    XLOGF(DBG1, "Bring link UP for interfaces: {}, {}", kVethNameX, kVethNameY);
    // bring UP link to trigger link UP event
    bringUpIntf(kVethNameX);
    bringUpIntf(kVethNameY);

    waitForLinkEvents({
        {kVethNameX, true, kVethKind, kVethGroup},
        {kVethNameY, true, kVethKind, kVethGroup},
    });
  }
}

/*
 * Spawn RQueue of `NetlinkEvent` to verify:
 *  1) ADDR_EVENT(ADD) is populated through replicate queue;
 *  2) RQueue can receive updates from different interfaces;
 *  3) verify attributes by cross-reference between:
 *      [ifName => IfAddress]
 *      and
 *      [ifIndex => ifName]
 */
TEST_F(NlMessageFixture, AddressEventPublication) {
  // Spawn RQueue to receive platformUpdate request for addr event
  auto netlinkEventsReader = netlinkEventsQ.getReader();
  folly::F14FastMap<int64_t, std::string> ifIndexToName;

  // Create CIDRNetwork addresses
  const folly::CIDRNetwork ipAddrX{folly::IPAddress("face:b00c::1"), 128};
  const folly::CIDRNetwork ipAddrY{folly::IPAddress("face:b00c::2"), 128};

  // Establish ifIndex -> ifName mapping
  auto links = nlSock->getAllLinks().get().value();
  for (const auto& link : links) {
    ifIndexToName.emplace(link.getIfIndex(), link.getLinkName());
  }

  auto waitForAddrEvent = [&](const std::string& ifName,
                              const folly::CIDRNetwork& ipAddr,
                              const bool& isValid) {
    auto startTime = std::chrono::steady_clock::now();
    while (true) {
      // check if it is beyond kProcTimeout
      auto endTime = std::chrono::steady_clock::now();
      if (endTime - startTime > kProcTimeout) {
        ASSERT_TRUE(0) << fmt::format(
            "Timeout receiving expected address event for intf: {}, address: {}. Time limit: {}",
            ifName,
            folly::IPAddress::networkToString(ipAddr),
            kProcTimeout.count());
      }
      auto req = netlinkEventsReader.get(); // perform read
      ASSERT_TRUE(req.hasValue());
      // get_if returns `nullptr` if targeted variant is NOT populated
      if (auto* addr = std::get_if<IfAddress>(&req.value())) {
        ASSERT_TRUE(ifIndexToName.count(addr->getIfIndex()));
        if (ifIndexToName.at(addr->getIfIndex()) == ifName &&
            addr->getPrefix().has_value() &&
            addr->getPrefix().value() == ipAddr && addr->isValid() == isValid) {
          return;
        }
      }
      // yield CPU
      std::this_thread::yield();
    }
  };

  /*
   *
   * Test add/delete address via Linux system call
   *
   */
  {
    XLOGF(
        DBG1,
        "Adding address for interfaces: {}, {} via system call",
        kVethNameX,
        kVethNameY);
    addAddress(kVethNameX, ipAddrX.first.str(), ipAddrX.second);
    addAddress(kVethNameY, ipAddrY.first.str(), ipAddrY.second);

    waitForAddrEvent(kVethNameX, ipAddrX, true);
    waitForAddrEvent(kVethNameY, ipAddrY, true);
  }

  {
    XLOGF(
        DBG1,
        "Removing address for interfaces: {}, {} via system call",
        kVethNameX,
        kVethNameY);
    deleteAddress(kVethNameX, ipAddrX.first.str(), ipAddrX.second);
    deleteAddress(kVethNameY, ipAddrY.first.str(), ipAddrY.second);

    waitForAddrEvent(kVethNameX, ipAddrX, false);
    waitForAddrEvent(kVethNameY, ipAddrY, false);
  }

  /*
   *
   * Test add/delete address via NetlinkProtocolSocket API
   *
   */
  std::vector<IfAddress> ifAddresses;
  {
    XLOGF(
        DBG1,
        "Adding address for interfaces: {}, {} via NetlinkProtocolSocket API",
        kVethNameX,
        kVethNameY);

    IfAddressBuilder builder1;
    auto ifAddr1 = builder1.setPrefix(ipAddrX)
                       .setIfIndex(ifIndexX)
                       .setScope(RT_SCOPE_UNIVERSE)
                       .setValid(true)
                       .build();
    EXPECT_EQ(0, nlSock->addIfAddress(ifAddr1).get());
    ifAddresses.emplace_back(ifAddr1);

    IfAddressBuilder builder2;
    auto ifAddr2 = builder2.setPrefix(ipAddrY)
                       .setIfIndex(ifIndexY)
                       .setScope(RT_SCOPE_UNIVERSE)
                       .setValid(true)
                       .build();
    EXPECT_EQ(0, nlSock->addIfAddress(ifAddr2).get());
    ifAddresses.emplace_back(ifAddr2);

    // Verify if addresses have been added
    waitForAddrEvent(kVethNameX, ipAddrX, true);
    waitForAddrEvent(kVethNameY, ipAddrY, true);

    auto kernelAddresses = nlSock->getAllIfAddresses().get().value();
    EXPECT_EQ(2, findAddressesInKernelAddresses(kernelAddresses, ifAddresses));
  }

  {
    XLOGF(
        DBG1,
        "Removing address for interfaces: {}, {} via NetlinkProtocolSocket API",
        kVethNameX,
        kVethNameY);

    IfAddressBuilder builder1;
    auto ifAddr1 = builder1.setPrefix(ipAddrX)
                       .setIfIndex(ifIndexX)
                       .setScope(RT_SCOPE_UNIVERSE)
                       .build();
    EXPECT_EQ(0, nlSock->deleteIfAddress(ifAddr1).get());

    IfAddressBuilder builder2;
    auto ifAddr2 = builder2.setPrefix(ipAddrY)
                       .setIfIndex(ifIndexY)
                       .setScope(RT_SCOPE_UNIVERSE)
                       .build();
    EXPECT_EQ(0, nlSock->deleteIfAddress(ifAddr2).get());

    // Verify if addresses have been deleted
    waitForAddrEvent(kVethNameX, ipAddrX, false);
    waitForAddrEvent(kVethNameY, ipAddrY, false);

    auto kernelAddresses = nlSock->getAllIfAddresses().get().value();
    EXPECT_EQ(0, findAddressesInKernelAddresses(kernelAddresses, ifAddresses));
  }
}

/*
 * Spawn RQueue of `NetlinkEvent` to verify:
 *  1) NEIGHBOR_EVENT(ADD) is populated through replicate queue;
 *  2) RQueue can receive updates of different address family;
 *  3) verify attributes: family/isReachable/link-address/ifIndex;
 */
TEST_F(NlMessageFixture, NeighborEventPublication) {
  // spawn RQueue to receive platformUpdate request for neigh event
  auto netlinkEventsReader = netlinkEventsQ.getReader();

  // Create CIDRNetwork addresses
  const folly::IPAddress addressV4{"172.8.0.1"};
  const folly::IPAddress addressV6{"face:b00c::1"};

  auto waitForNeighborEvent = [&](const folly::IPAddress& ipAddr,
                                  const folly::MacAddress& macAddress,
                                  const bool& isReachable) {
    auto startTime = std::chrono::steady_clock::now();
    while (true) {
      // check if it is beyond kProcTimeout
      auto endTime = std::chrono::steady_clock::now();
      if (endTime - startTime > kProcTimeout) {
        ASSERT_TRUE(0) << fmt::format(
            "Timeout receiving expected neighbor event for ip address: {}, mac address: {}, isReachable: {}, Time limit: {}",
            ipAddr.str(),
            macAddress.toString(),
            isReachable,
            kProcTimeout.count());
      }
      auto req = netlinkEventsReader.get(); // perform read
      ASSERT_TRUE(req.hasValue());
      // get_if returns `nullptr` if targeted variant is NOT populated
      if (auto* neigh = std::get_if<Neighbor>(&req.value())) {
        if (neigh->getDestination() == ipAddr &&
            neigh->isReachable() == isReachable &&
            neigh->getFamily() == (ipAddr.isV4() ? AF_INET : AF_INET6)) {
          // ATTN: neighbor delete msg doesn't have link address field populated
          if (isReachable && neigh->getLinkAddress().has_value() &&
              neigh->getLinkAddress().value() == macAddress) {
            return;
          } else if ((!isReachable) && (!neigh->getLinkAddress().has_value())) {
            return;
          }
        }
      }
      // yield CPU
      std::this_thread::yield();
    }
  };

  {
    addV4NeighborEntry(kVethNameX, addressV4, kLinkAddr1);
    addV6NeighborEntry(kVethNameX, addressV6, kLinkAddr2);

    waitForNeighborEvent(addressV4, kLinkAddr1, true);
    waitForNeighborEvent(addressV6, kLinkAddr2, true);
  }

  {
    deleteV4NeighborEntry(kVethNameX, addressV4, kLinkAddr1);
    deleteV6NeighborEntry(kVethNameX, addressV6, kLinkAddr2);

    waitForNeighborEvent(addressV4, kLinkAddr1, false);
    waitForNeighborEvent(addressV6, kLinkAddr2, false);
  }
}

/*
 * Check empty route from kernel
 */
TEST_F(NlMessageFixture, EmptyRoute) {
  auto kernelRoutesV4 = nlSock->getIPv4Routes(kRouteProtoId).get().value();
  auto kernelRoutesV6 = nlSock->getIPv6Routes(kRouteProtoId).get().value();

  EXPECT_EQ(0, kernelRoutesV4.size());
  EXPECT_EQ(0, kernelRoutesV6.size());
}

/*
 * Add an invalid IP route with unsupported family.
 * Verify it won't be programmed.
 */
TEST_F(NlMessageFixture, InvalidIpRoute) {
  std::vector<NextHop> path;
  Route route;
  uint32_t ackCount{0};

  path.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      ipAddrY1V6,
      ifIndexX,
      1 /* default weight */));
  route = buildRoute(
      kRouteProtoId, /* proto */
      std::nullopt, /* prefix */
      std::nullopt, /* mpls label */
      path /* nexthops */);

  ackCount = getAckCount();
  // family is by default AF_UNSPEC
  EXPECT_EQ(-EPROTONOSUPPORT, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_EQ(getAckCount(), ackCount);

  // family is by default AF_UNSPEC
  EXPECT_EQ(-EPROTONOSUPPORT, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount()); // ESRCH is ignored in error count
  EXPECT_EQ(getAckCount(), ackCount);
}

/*
 * Verify adding interface route to different routing table.
 */
TEST_F(NlMessageFixture, InterfacePrefixRoute) {
  uint32_t ackCount{0};
  folly::CIDRNetwork network =
      folly::IPAddress::createNetwork(ipAddrX1V4.str() + "/31");

  // add interface prefix route to different route table
  fbnl::RouteBuilder rtBuilder;
  auto route = rtBuilder.setDestination(network)
                   .setRouteTable(kRouteTableId)
                   .setProtocolId(kRouteProtoId)
                   .setValid(true)
                   .setOIf(ifIndexX)
                   .build();

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);
}

/*
 * Validate unicast route with 1 next-hop and no labels
 */
TEST_F(NlMessageFixture, V4RouteOverV6NextHop) {
  uint32_t ackCount{0};
  folly::CIDRNetwork network = folly::IPAddress::createNetwork("10.10.0.0/24");
  std::vector<NextHop> paths;

  paths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      ipAddrY1V6, /* NH address */
      ifIndexX /* egress interface */));
  paths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      ipAddrY2V6, /* NH address */
      ifIndexX /* egress interface */));
  auto route = buildRoute(kRouteProtoId, network, std::nullopt, paths);

  // add route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is added
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  // delete route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

/*
 * Add different routes for different protocols
 *  - add both v4 routes for BGP protocolId and verify
 *  - add both v6 routes for Open/R protocolId and verify
 *  - delete ALL the routes and verify
 */
TEST_F(NlMessageFixture, MultiProtocolDiffRoute) {
  uint32_t ackCount{0};
  std::vector<NextHop> v4Paths, v6Paths;
  std::vector<Route> v4Routes, v6Routes;

  /*
   *
   * Prepare routes data structure for both BGP and Open/R protocolId
   *
   */
  {
    // V4 routes for BGP protocolId
    folly::CIDRNetwork prefix1V4 =
        folly::IPAddress::createNetwork("10.10.0.0/24");
    folly::CIDRNetwork prefix2V4 =
        folly::IPAddress::createNetwork("20.20.0.0/24");
    // V6 routes for Open/R protocolId
    folly::CIDRNetwork prefix1V6 = folly::IPAddress::createNetwork("fd00::/64");
    folly::CIDRNetwork prefix2V6 = folly::IPAddress::createNetwork("fe00::/64");

    v4Paths.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        ipAddrY1V4, /* NH address */
        ifIndexY /* interface index */));
    v6Paths.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        ipAddrY1V6, /* NH address */
        ifIndexX /* interface index */));
    v4Routes.emplace_back(
        buildRoute(kBgpProtoId, prefix1V4, std::nullopt, v4Paths));
    v4Routes.emplace_back(
        buildRoute(kBgpProtoId, prefix2V4, std::nullopt, v4Paths));
    v6Routes.emplace_back(
        buildRoute(kRouteProtoId, prefix1V6, std::nullopt, v6Paths));
    v6Routes.emplace_back(
        buildRoute(kRouteProtoId, prefix2V6, std::nullopt, v6Paths));
  }

  /*
   *
   * Add route for BGP protocolId
   *
   */
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(v4Routes.front()).get());
    EXPECT_EQ(0, nlSock->addRoute(v4Routes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 2);

    auto kernelRoutesV4 = nlSock->getIPv4Routes(kBgpProtoId).get().value();
    auto kernelRoutesV6 = nlSock->getIPv6Routes(kBgpProtoId).get().value();
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV4, v4Routes.front()));
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV4, v4Routes.back()));
    EXPECT_EQ(0, kernelRoutesV6.size());
  }

  /*
   *
   * Add route for Open/R protocolId
   *
   */
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(v6Routes.front()).get());
    EXPECT_EQ(0, nlSock->addRoute(v6Routes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 2);

    auto kernelRoutesV4 = nlSock->getIPv4Routes(kRouteProtoId).get().value();
    auto kernelRoutesV6 = nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV6, v6Routes.front()));
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV6, v6Routes.back()));
    EXPECT_EQ(0, kernelRoutesV4.size());
  }

  /*
   *
   * Delete route for both BGP and Open/R protocolId
   *
   */
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->deleteRoute(v4Routes.front()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(v4Routes.back()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(v6Routes.front()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(v6Routes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 4);

    // verify route is deleted
    auto kernelBgpRoutesV4 = nlSock->getIPv4Routes(kBgpProtoId).get().value();
    auto kernelBgpRoutesV6 = nlSock->getIPv6Routes(kBgpProtoId).get().value();
    auto kernelOpenrRoutesV4 =
        nlSock->getIPv4Routes(kRouteProtoId).get().value();
    auto kernelOpenrRoutesV6 =
        nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_EQ(0, kernelBgpRoutesV4.size());
    EXPECT_EQ(0, kernelBgpRoutesV6.size());
    EXPECT_EQ(0, kernelOpenrRoutesV4.size());
    EXPECT_EQ(0, kernelOpenrRoutesV6.size());
  }
}

/*
 * Add same route(same NHs) for different protocols:
 *  - add 1 v4 and 1 v6 route for BGP protocolId
 *  - add 1 v4 and 1 v6 route for Open/R protocolId
 *  - verify kernel will program different routes with different priority;
 *
 * ATTN:
 * This test ONLY make sure netlinkProtocolSocket can program SAME routes
 * with different priority to kernel. This test doesn't verify `route-selection`
 * behavior based on different priorities. This can be added as a separate test
 * case.
 */
TEST_F(NlMessageFixture, MultiProtocolSameRoute) {
  uint32_t ackCount{0};
  std::vector<NextHop> v4Paths, v6Paths;
  std::vector<Route> bgpRoutes, openrRoutes;
  // V4 routes for BGP protocolId
  folly::CIDRNetwork prefixV4 = folly::IPAddress::createNetwork("10.10.0.0/24");
  // V6 routes for Open/R protocolId
  folly::CIDRNetwork prefixV6 = folly::IPAddress::createNetwork("fd00::/64");

  /*
   *
   * Prepare routes data structure for both BGP and Open/R protocolId
   *
   */
  {
    v4Paths.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        ipAddrY1V4, /* NH address */
        ifIndexY /* interface index */));
    v6Paths.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        ipAddrY1V6, /* NH address */
        ifIndexX /* interface index */));
    bgpRoutes.emplace_back(
        buildRoute(kBgpProtoId, prefixV4, std::nullopt, v4Paths));
    bgpRoutes.emplace_back(
        buildRoute(kBgpProtoId, prefixV6, std::nullopt, v6Paths));
    openrRoutes.emplace_back(
        buildRoute(kRouteProtoId, prefixV4, std::nullopt, v4Paths));
    openrRoutes.emplace_back(
        buildRoute(kRouteProtoId, prefixV6, std::nullopt, v6Paths));
  }

  /*
   *
   * Add route for BGP protocolId
   *
   */
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(bgpRoutes.front()).get());
    EXPECT_EQ(0, nlSock->addRoute(bgpRoutes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 2);

    auto kernelRoutesV4 = nlSock->getIPv4Routes(kBgpProtoId).get().value();
    auto kernelRoutesV6 = nlSock->getIPv6Routes(kBgpProtoId).get().value();
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV4, bgpRoutes.front()));
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV6, bgpRoutes.back()));
  }

  /*
   *
   * Add route for Open/R protocolId
   *
   */
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(openrRoutes.front()).get());
    EXPECT_EQ(0, nlSock->addRoute(openrRoutes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 2);

    auto kernelRoutesV4 = nlSock->getIPv4Routes(kRouteProtoId).get().value();
    auto kernelRoutesV6 = nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV4, openrRoutes.front()));
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutesV6, openrRoutes.back()));
  }

  /*
   *
   * Delete route for both BGP and Open/R protocolId
   *
   */
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->deleteRoute(bgpRoutes.front()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(bgpRoutes.back()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(openrRoutes.front()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(openrRoutes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 4);

    // verify route is deleted
    auto kernelRoutes = nlSock->getAllRoutes().get().value();
    int16_t count = 0;
    for (auto const& r : kernelRoutes) {
      if (r.getDestination() == prefixV4 || r.getDestination() == prefixV6) {
        ++count;
      }
    }
    ASSERT_EQ(0, count);
  }
}

/*
 * Add IPv6 route with 48 push label next-hops
 */
TEST_F(NlMessageFixture, IpRouteMultipleLabelNextHops) {
  uint32_t ackCount{0};
  std::vector<NextHop> paths;

  // create label next hop
  for (uint32_t i = 0; i < 48; i++) {
    outLabel6[0] = outLabel6[0] + 10 + i;
    paths.emplace_back(buildNextHop(
        outLabel6, /* push labels */
        std::nullopt, /* swap labels */
        thrift::MplsActionCode::PUSH, /* MPLS action */
        ipAddrY1V6, /* gateway */
        ifIndexX /* ifIndex */));
  }
  auto route = buildRoute(kRouteProtoId, ipPrefix5, std::nullopt, paths);

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify getAllRoutes for multiple label PUSH nexthops
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify v6 route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, MaxPayloadExceeded) {
  /*
   * check for max payload handling. Add nexthops that exceeds payload size
   * Should error out
   */

  std::vector<NextHop> paths;
  struct v6Addr addr6{{{0}}};
  for (uint32_t i = 0; i < 200; i++) {
    addr6.u32_addr[0] = htonl(0xfe800000 + i);
    folly::IPAddress ipAddress = folly::IPAddress::fromBinary(
        folly::ByteRange(
            static_cast<const unsigned char*>(&addr6.u8_addr[0]), 16));
    paths.push_back(buildNextHop(
        outLabel5,
        std::nullopt,
        thrift::MplsActionCode::PHP,
        ipAddress,
        ifIndexY));
  }

  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel4, paths);
  EXPECT_EQ(ENOBUFS, nlSock->addRoute(route).get());
}

TEST_F(NlMessageFixture, PopLabel) {
  // pop label to loopback i/f

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::POP_AND_LOOKUP,
      std::nullopt,
      ifIndexLo));
  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel3, paths);
  ackCount = getAckCount();
  // create label next hop
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for single POP nexthop
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, PopMultipleNextHops) {
  // pop labels to different interfaces

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::POP_AND_LOOKUP,
      std::nullopt,
      ifIndexLo));
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::POP_AND_LOOKUP,
      std::nullopt,
      ifIndexY));
  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel3, paths);
  ackCount = getAckCount();
  // create label next hop
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for single POP nexthop
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, LabelRouteLabelNexthop) {
  /*
   * Add label route with single path label next with one label
   * outoing IF is vethTestY
   */

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      std::nullopt,
      swapLabel,
      thrift::MplsActionCode::SWAP,
      ipAddrY1V6,
      ifIndexX));
  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel3, paths);
  ackCount = getAckCount();
  // create label next hop
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for single SWAP label nexthop
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, LabelRouteLabelNexthops) {
  /*
   * Add label route with multiple SWAP label nexthops
   * outoing IF is vethTestY
   */

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      std::nullopt,
      swapLabel,
      thrift::MplsActionCode::SWAP,
      ipAddrY1V6,
      ifIndexX));

  paths.push_back(buildNextHop(
      std::nullopt,
      swapLabel1,
      thrift::MplsActionCode::SWAP,
      ipAddrY2V6,
      ifIndexX));

  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel3, paths);
  ackCount = getAckCount();
  // create label next hop
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for muliple SWAP label nexthop
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, NlErrorMessage) {
  /*
   * Add label route with single path label next with one label
   * and an invalid outgoing I/F. Function should return Fail
   * and the nlmsg error should increase
   */

  std::vector<NextHop> paths;
  uint32_t invalidIfindex = 1000;
  paths.push_back(buildNextHop(
      std::nullopt,
      swapLabel,
      thrift::MplsActionCode::SWAP,
      ipAddrY1V6,
      invalidIfindex));
  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel3, paths);
  EXPECT_EQ(0, getErrorCount());
  // create label next hop
  EXPECT_EQ(-ENODEV, nlSock->addRoute(route).get());
  EXPECT_NE(0, getErrorCount());
}

TEST_F(NlMessageFixture, InvalidMplsRoute) {
  /*
   * Add two routes, one valid and the other invalid. Only one should be
   * sent to program
   */

  std::vector<NextHop> paths1;
  std::vector<Route> routes;
  uint32_t ackCount{0};
  /*
   * Valid route with non-zero push labels.
   * NOTE: IP routes can only have `PUSH` instructions on their next-hops.
   * Linux 5.2+ have implemented a strict check on invalid mpls action
   */
  paths1.push_back(buildNextHop(
      std::vector<int32_t>{outLabel1},
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      ipAddrY1V6,
      ifIndexX,
      1));
  routes.emplace_back(
      buildRoute(kRouteProtoId, ipPrefix1, std::nullopt, paths1));

  std::vector<NextHop> paths2;
  // Invalid route, send PUSH without labels
  paths2.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      ipAddrY1V6,
      ifIndexX,
      1));
  routes.emplace_back(
      buildRoute(kRouteProtoId, ipPrefix2, std::nullopt, paths2));

  ackCount = getAckCount();
  EXPECT_EQ(0, getErrorCount());
  // create label next hop
  EXPECT_EQ(0, nlSock->addRoute(routes.at(0)).get());
  EXPECT_EQ(EINVAL, nlSock->addRoute(routes.at(1)).get());
  EXPECT_EQ(0, getErrorCount());
  // programmed 2 routes but should have received only 1 ack
  EXPECT_GE(getAckCount(), ackCount + 1);

  /*
   * delete needs only the destination prefix or label, doesn't
   * matter if the nexthop is valid or not. In this case delete will
   * be called for both routes but only one route is installed. Kernel
   * will return an error
   */
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(routes.at(0)).get());
  EXPECT_EQ(-ESRCH, nlSock->deleteRoute(routes.at(1)).get());
  EXPECT_EQ(0, getErrorCount()); // ESRCH is ignored in error count
  // deleting 2 routes but should have received only 1 ack
  EXPECT_GE(getAckCount(), ackCount + 1);
}

TEST_F(NlMessageFixture, LabelRouteV4Nexthop) {
  // Add label route with single path label with PHP nexthop

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::PHP,
      ipAddrY1V4,
      ifIndexY));
  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel5, paths);

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify getAllRoutes
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, LabelRouteAutoResolveInterfaceIndex) {
  // Add label route with single path label with PHP nexthop

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::PHP,
      ipAddrY1V4Peer,
      std::nullopt)); // NOTE: No interface index
  paths.emplace_back(buildNextHop(
      std::nullopt,
      swapLabel, // SWAP label
      thrift::MplsActionCode::SWAP,
      ipAddrX1V4Peer,
      std::nullopt)); // NOTE: No interface index
  auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel5, paths);
  LOG(INFO) << "Adding route: " << route.str();
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  /*
   *
   * Kernel will report next-hops with resolved interface index
   *
   */
  std::vector<NextHop> resolvedPaths;
  resolvedPaths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::PHP,
      ipAddrY1V4Peer,
      ifIndexY)); // NOTE: interface index should resolve to ifIndexY
  resolvedPaths.emplace_back(buildNextHop(
      std::nullopt,
      swapLabel, // SWAP label
      thrift::MplsActionCode::SWAP,
      ipAddrX1V4Peer,
      ifIndexX)); // NOTE: interface index should resolve to ifIndexX

  auto resolvedRoute =
      buildRoute(kRouteProtoId, std::nullopt, inLabel5, resolvedPaths);

  // verify that resolvedRoute shows up in kernel
  auto kernelRoutes = nlSock->getMplsRoutes(kRouteProtoId).get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, resolvedRoute));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getMplsRoutes(kRouteProtoId).get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, resolvedRoute));
}

TEST_F(NlMessageFixture, LabelRoutePHPNexthop) {
  // Add label route with single path label with PHP nexthop

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::PHP,
      ipAddrY1V6,
      ifIndexX));
  auto route1 = buildRoute(kRouteProtoId, std::nullopt, inLabel4, paths);

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route1).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for single hop MPLS PHP
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route1));

  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      thrift::MplsActionCode::PHP,
      ipAddrY2V6,
      ifIndexX));

  auto route2 = buildRoute(kRouteProtoId, std::nullopt, inLabel4, paths);

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route2).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for multiple next hop MPLS PHP
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route2));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route2).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route2));
}

TEST_F(NlMessageFixture, IpV4RouteLabelNexthopAutoResolveInterface) {
  /*
   * Add IPv4 route with single path label next with one label
   * outoing IF is vethTestY
   */

  uint32_t ackCount{0};
  folly::CIDRNetwork ipPrefix1V4 =
      folly::IPAddress::createNetwork("10.10.0.0/24");
  std::vector<NextHop> paths{buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      ipAddrY1V4Peer,
      std::nullopt)}; // NOTE: No next-hop. We expect it to auto resolve.
  auto route = buildRoute(kRouteProtoId, ipPrefix1V4, std::nullopt, paths);

  ackCount = getAckCount();
  // create ipv4 route with label nexthop
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  // should have received one ack with status = 0
  EXPECT_GE(getAckCount(), ackCount + 1);

  // Kernel will report next-hops with resolved interface index
  std::vector<NextHop> resolvedPaths{buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      ipAddrY1V4Peer,
      ifIndexY)}; // NOTE: Kernel will resolve this next-hop
  auto resolvedRoute =
      buildRoute(kRouteProtoId, ipPrefix1V4, std::nullopt, resolvedPaths);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for IPv4 nexthops
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, resolvedRoute));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, resolvedRoute));
}

TEST_F(NlMessageFixture, MaxLabelStackTest) {
  /*
   * Add IPv4 route with 16 labels in the nexthop (which is max)
   * outoing IF is vethTestY
   */

  uint32_t ackCount{0};
  folly::CIDRNetwork ipPrefix1V4 =
      folly::IPAddress::createNetwork("11.10.0.0/24");
  std::vector<NextHop> paths;
  std::vector<int32_t> labels(16);
  std::iota(std::begin(labels), std::end(labels), 701);
  paths.push_back(buildNextHop(
      labels,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      ipAddrY1V4,
      ifIndexY,
      1));
  paths.push_back(buildNextHop(
      std::nullopt, std::nullopt, std::nullopt, ipAddrY1V4, ifIndexY, 1));
  auto route = buildRoute(kRouteProtoId, ipPrefix1V4, std::nullopt, paths);

  ackCount = getAckCount();
  // create ipv4 route with label nexthop
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  // should have received one ack with status = 0
  EXPECT_GE(getAckCount(), ackCount + 1);

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getAllRoutes for max 16 labels
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

TEST_F(NlMessageFixture, MultipleLabelRoutes) {
  /*
   * Add IPv6 route with single path label next with one label
   * outoing IF is vethTestY
   */

  uint32_t ackCount{0};
  uint32_t count{20000};
  std::vector<NextHop> paths;
  // create label next hop
  paths.push_back(buildNextHop(
      std::nullopt,
      swapLabel,
      thrift::MplsActionCode::SWAP,
      ipAddrY1V6,
      ifIndexX));
  std::vector<Route> labelRoutes;
  for (uint32_t i = 0; i < count; i++) {
    labelRoutes.push_back(
        buildRoute(kRouteProtoId, std::nullopt, 600 + i, paths));
  }

  ackCount = getAckCount();
  LOG(INFO) << "Adding " << count << " label routes";
  {
    std::vector<folly::SemiFuture<int>> futures;
    for (auto& route : labelRoutes) {
      futures.emplace_back(nlSock->addRoute(route));
    }
    EXPECT_EQ(
        NetlinkProtocolSocket::collectReturnStatus(std::move(futures)).get(),
        folly::Unit());
  }
  LOG(INFO) << "Done adding " << count << " label routes";
  EXPECT_GE(getAckCount(), ackCount + count);
  EXPECT_EQ(0, getErrorCount());

  LOG(INFO) << "Getting all routes...";
  // verify Netlink getMplsRoutes at scale
  auto kernelRoutes = nlSock->getMplsRoutes(kRouteProtoId).get().value();
  LOG(INFO) << "Checking if all routes are added to kernel";
  EXPECT_EQ(kernelRoutes.size(), labelRoutes.size());
  EXPECT_EQ(findRoutesInKernelRoutes(kernelRoutes, labelRoutes), count);

  ackCount = getAckCount();
  {
    std::vector<folly::SemiFuture<int>> futures;
    for (auto& route : labelRoutes) {
      futures.emplace_back(nlSock->deleteRoute(route));
    }
    EXPECT_EQ(
        NetlinkProtocolSocket::collectReturnStatus(std::move(futures)).get(),
        folly::Unit());
  }
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + count);

  // verify route deletions
  kernelRoutes = nlSock->getMplsRoutes(kRouteProtoId).get().value();
  EXPECT_EQ(0, kernelRoutes.size());
}

/*
 * Flap multiple links up and down and stress test link events
 */
TEST_F(NlMessageFixture, LinkFlapScaleTest) {
  // Spawn RQueue to receive netlink event
  auto netlinkEventsReader = netlinkEventsQ.getReader();
  const int32_t linkCount{100};
  const int32_t flapCount{10};

  auto checkLinkEventCount = [&](int32_t cnt) {
    auto startTime = std::chrono::steady_clock::now();
    while (cnt > 0) {
      // check if it is beyond kProcTimeout
      auto endTime = std::chrono::steady_clock::now();
      if (endTime - startTime > kProcTimeout) {
        ASSERT_TRUE(0) << fmt::format(
            "Timeout receiving {} link event. Time limit: {}",
            cnt,
            kProcTimeout.count());
      }
      auto req = netlinkEventsReader.get(); // perform read
      ASSERT_TRUE(req.hasValue());
      // get_if returns `nullptr` if targeted variant is NOT populated
      if (std::get_if<Link>(&req.value())) {
        --cnt;
      }
    }

    auto endTime = std::chrono::steady_clock::now();
    const auto elapsedTime =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            endTime - startTime)
            .count();

    XLOGF(DBG1, "Took: {}ms to receive all link events", elapsedTime);
  };

  // Create link paris to stress testing link-flapping
  for (int i = 0; i < linkCount; i++) {
    const std::string vethNameA{"vethTestA" + std::to_string(i)};
    const std::string vethNameB{"vethTestB" + std::to_string(i)};
    addIntfPair(vethNameA, vethNameB);
  }

  // Simulate flapping of linkCount of links
  for (int flap = 0; flap < flapCount; flap++) {
    // Bring up links
    for (int i = 0; i < linkCount; i++) {
      const std::string vethNameA{"vethTestA" + std::to_string(i)};
      const std::string vethNameB{"vethTestB" + std::to_string(i)};
      bringUpIntf(vethNameA);
      bringUpIntf(vethNameB);
    }
    // Bring down links
    for (int i = 0; i < linkCount; i++) {
      const std::string vethNameA{"vethTestA" + std::to_string(i)};
      const std::string vethNameB{"vethTestB" + std::to_string(i)};
      bringDownIntf(vethNameA);
      bringDownIntf(vethNameB);
    }
  }

  // Verify 2 * linkCount * flapCount (vethNameA + vethNameB) events
  checkLinkEventCount(2 * linkCount * flapCount);

  // Cleanup
  for (int i = 0; i < linkCount; i++) {
    const std::string vethNameA{"vethTestA" + std::to_string(i)};
    deleteIntfPair(vethNameA);
  }
}

/*
 * Add and remove 250 IPv4 and IPv6 addresses (total 500).
 * Verify addresses has been added/deleted from kernel.
 */
TEST_F(NlMessageFixture, AddrScaleTest) {
  const int addrCount{250};
  std::vector<IfAddress> ifAddresses;

  for (int i = 0; i < addrCount; i++) {
    IfAddressBuilder builder;
    folly::CIDRNetwork prefix1{
        folly::IPAddress("face:d00d::" + std::to_string(i)), 128};
    auto ifAddr = builder.setPrefix(prefix1)
                      .setIfIndex(ifIndexX)
                      .setScope(RT_SCOPE_UNIVERSE)
                      .setValid(true)
                      .build();
    EXPECT_EQ(0, nlSock->addIfAddress(ifAddr).get());
    ifAddresses.emplace_back(ifAddr);

    IfAddressBuilder ipv4builder;
    folly::CIDRNetwork prefix2{
        folly::IPAddress("10.0." + std::to_string(i) + ".0"), 32};
    auto ifAddrV4 = ipv4builder.setPrefix(prefix2)
                        .setIfIndex(ifIndexX)
                        .setScope(RT_SCOPE_UNIVERSE)
                        .setValid(true)
                        .build();
    EXPECT_EQ(0, nlSock->addIfAddress(ifAddrV4).get());
    ifAddresses.emplace_back(ifAddrV4);
  }

  // Verify if addresses have been added
  auto kernelAddresses = nlSock->getAllIfAddresses().get().value();
  EXPECT_EQ(
      2 * addrCount,
      findAddressesInKernelAddresses(kernelAddresses, ifAddresses));

  for (int i = 0; i < addrCount; i++) {
    IfAddressBuilder builder;
    folly::CIDRNetwork prefix1{
        folly::IPAddress("face:d00d::" + std::to_string(i)), 128};
    builder.setPrefix(prefix1).setIfIndex(ifIndexX).setScope(RT_SCOPE_UNIVERSE);
    EXPECT_EQ(0, nlSock->deleteIfAddress(builder.build()).get());

    IfAddressBuilder ipv4builder;
    folly::CIDRNetwork prefix2{
        folly::IPAddress("10.0." + std::to_string(i) + ".0"), 32};
    ipv4builder.setPrefix(prefix2).setIfIndex(ifIndexX).setScope(
        RT_SCOPE_UNIVERSE);
    EXPECT_EQ(0, nlSock->deleteIfAddress(ipv4builder.build()).get());
  }

  // Verify if addresses have been deleted
  kernelAddresses = nlSock->getAllIfAddresses().get().value();
  EXPECT_EQ(0, findAddressesInKernelAddresses(kernelAddresses, ifAddresses));
}

/**
 * Verifies that MPLS UCMP returns expected error code (invalid argument)
 */
TEST_F(NlMessageFixture, MplsUcmpError) {
  /*
   *
   * POP next-hop
   *
   */
  {
    std::vector<NextHop> paths{buildNextHop(
        std::nullopt,
        std::nullopt,
        thrift::MplsActionCode::POP_AND_LOOKUP,
        std::nullopt,
        std::nullopt,
        3 /* non-default weight */)};
    auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel1, paths);
    EXPECT_EQ(-EINVAL, nlSock->addRoute(route).get());
  }

  /*
   *
   * PHP next-hop
   *
   */
  {
    std::vector<NextHop> paths{buildNextHop(
        std::nullopt,
        std::nullopt,
        thrift::MplsActionCode::PHP,
        ipAddrX1V6,
        ifIndexY,
        3 /* non-default weight */)};
    auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel1, paths);
    EXPECT_EQ(-EINVAL, nlSock->addRoute(route).get());
  }

  /*
   *
   * SWAP next-hop
   *
   */
  {
    std::vector<NextHop> paths{buildNextHop(
        std::nullopt,
        swapLabel1,
        thrift::MplsActionCode::SWAP,
        ipAddrX1V6,
        ifIndexY,
        3 /* non-default weight */)};
    auto route = buildRoute(kRouteProtoId, std::nullopt, inLabel1, paths);
    EXPECT_EQ(-EINVAL, nlSock->addRoute(route).get());
  }
}

/*
 * Verifies link add/delete API
 * Requires GRE module, modprobe ip_gre, modprobe ip6_gre
 */
TEST_F(NlMessageFixture, LinkAddDelete) {
  auto getLinkMap = [&]() {
    auto links = nlSock->getAllLinks().get().value();
    folly::F14FastMap<std::string, openr::fbnl::Link> nameToLink;
    for (const auto& link : links) {
      nameToLink[link.getLinkName()] = link;
    }
    return nameToLink;
  };

  uint32_t ackCount{0};

  {
    // initial state, should have kVethNameX, kVethNameY, state up
    auto linkMap = getLinkMap();
    ASSERT_TRUE(linkMap.count(kVethNameX));
    auto vethX = linkMap.at(kVethNameX);
    EXPECT_TRUE(vethX.isUp());
    ASSERT_TRUE(linkMap.count(kVethNameY));
    auto vethY = linkMap.at(kVethNameY);
    EXPECT_TRUE(vethY.isUp());
  }

  // Test gre interfaces
  {
    const auto kLocalAddr = folly::IPAddress("192.0.2.0");
    const auto kRemoteAddr = folly::IPAddress("192.0.2.1");
    const std::string kGreName{"greTest"};
    const GreInfo greInfo(kLocalAddr, kRemoteAddr, 64);
    const auto greLink = LinkBuilder()
                             .setLinkName(kGreName)
                             .setLinkKind("gre")
                             .setGreInfo(greInfo)
                             .setFlags(IFF_UP)
                             .build();
    // cleanup old interface if any
    deleteIntfPair(kGreName);
    auto linkMap = getLinkMap();
    EXPECT_FALSE(linkMap.count(kGreName));

    // add link
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addLink(greLink).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);
    linkMap = getLinkMap();
    ASSERT_TRUE(linkMap.count(kGreName));
    const auto actualGreLink = linkMap.at(kGreName);
    EXPECT_EQ("gre", actualGreLink.getLinkKind());
    EXPECT_EQ(kLocalAddr, actualGreLink.getGreInfo()->getLocalAddr());
    EXPECT_EQ(kRemoteAddr, actualGreLink.getGreInfo()->getRemoteAddr());
    EXPECT_EQ(64, actualGreLink.getGreInfo()->getTtl());
    // link is up
    EXPECT_TRUE(actualGreLink.isUp());

    // delete link
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->deleteLink(greLink).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);
    linkMap = getLinkMap();
    EXPECT_FALSE(linkMap.count(kGreName));
  }

  // Test ipv6 gre interfaces
  {
    const auto kLocalAddr = folly::IPAddress("2001:DB8::1");
    const auto kRemoteAddr = folly::IPAddress("2001:DB8::2");
    const std::string kGreV6Name{"greV6Test"};
    const GreInfo greInfo(kLocalAddr, kRemoteAddr, 64);
    const auto greLink = LinkBuilder()
                             .setLinkName(kGreV6Name)
                             .setLinkKind("ip6gre")
                             .setGreInfo(greInfo)
                             .setFlags(IFF_UP)
                             .build();
    // cleanup old interface if any
    deleteIntfPair(kGreV6Name);
    auto linkMap = getLinkMap();
    EXPECT_FALSE(linkMap.count(kGreV6Name));

    // add link
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addLink(greLink).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);
    linkMap = getLinkMap();
    ASSERT_TRUE(linkMap.count(kGreV6Name));
    const auto actualGreLink = linkMap.at(kGreV6Name);
    EXPECT_EQ("ip6gre", actualGreLink.getLinkKind());
    EXPECT_EQ(kLocalAddr, actualGreLink.getGreInfo()->getLocalAddr());
    EXPECT_EQ(kRemoteAddr, actualGreLink.getGreInfo()->getRemoteAddr());
    EXPECT_EQ(64, actualGreLink.getGreInfo()->getTtl());
    // link is up
    EXPECT_TRUE(actualGreLink.isUp());

    // delete link
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->deleteLink(greLink).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);
    linkMap = getLinkMap();
    EXPECT_FALSE(linkMap.count(kGreV6Name));
  }
}

/*
 * Validate route table with large id
 *
 * Add a route with table id larger than 255, verify that route is added, route
 * table is set correctly.
 * Delete the route, verify that route is removed.
 */
TEST_F(NlMessageFixture, RouteTableIdTest) {
  uint32_t ackCount{0};
  folly::CIDRNetwork network = folly::IPAddress::createNetwork("192.0.2.0/24");
  const uint32_t kTestRouteTableId = 1000;
  const auto nexthop = NextHopBuilder()
                           .setIfIndex(ifIndexY)
                           .setLabelAction(openr::thrift::MplsActionCode::PUSH)
                           .setPushLabels({outLabel1})
                           .build();
  const auto filter = RouteBuilder()
                          .setProtocolId(kRouteProtoId)
                          .setRouteTable(kTestRouteTableId)
                          .build();

  const auto before = nlSock->getRoutes(filter).get().value();

  // add route
  const auto route = RouteBuilder()
                         .setDestination(network)
                         .setProtocolId(kRouteProtoId)
                         .setRouteTable(kTestRouteTableId)
                         .addNextHop(nexthop)
                         .build();
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);
  // verify route is added
  bool found{false};
  auto after = nlSock->getRoutes(filter).get().value();
  for (const auto& r : after) {
    if (r.getDestination() == network && r.getProtocolId() == kRouteProtoId &&
        r.getRouteTable() == kTestRouteTableId) {
      found = true;
    }
  }
  EXPECT_TRUE(found);

  // delete route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is deleted
  after = nlSock->getRoutes(filter).get().value();
  EXPECT_EQ(before.size(), after.size());
}

/*
 * Tests getAllRules API and validates parsed message
 */
TEST_F(NlMessageFixture, ParseRuleMessageTest) {
  /*
   * Validates that rules contain the following three
   *
   * At startup time the kernel configures the default RPDB consisting
   * of three rules:
   * 1.     Priority: 0, Selector: match anything, Action: lookup
   *       routing table local (ID 255).
   * 2.     Priority: 32766, Selector: match anything, Action: lookup
   *       routing table main (ID 254).
   * 3.     Priority: 32767, Selector: match anything, Action: lookup
   *       routing table default (ID 253).
   * https://man7.org/linux/man-pages/man8/ip-rule.8.html
   */
  using namespace ::testing;

  // priority 0 -> nullopt
  const Rule rule1(AF_INET, FR_ACT_TO_TBL, RT_TABLE_LOCAL);
  const Rule rule2(AF_INET, FR_ACT_TO_TBL, RT_TABLE_MAIN, std::nullopt, 32766);
  const Rule rule3(
      AF_INET, FR_ACT_TO_TBL, RT_TABLE_DEFAULT, std::nullopt, 32767);
  const auto rules = nlSock->getAllRules().get().value();
  EXPECT_THAT(rules, AllOf(Contains(rule1), Contains(rule2), Contains(rule3)));
}

/*
 * Tests rule add/del API
 * Add and delete a v4/v6 rule, verify the operations.
 */
TEST_F(NlMessageFixture, RuleAddDeleteTest) {
  using namespace ::testing;

  const auto before = nlSock->getAllRules().get().value();
  uint32_t ackCount{0};
  const Rule ruleV4(AF_INET, FR_ACT_TO_TBL, 1234, 4567, 33000);
  const Rule ruleV6(AF_INET6, FR_ACT_TO_TBL, 2345, 6789, 33001);
  EXPECT_THAT(before, AllOf(Not(Contains(ruleV4)), Not(Contains(ruleV6))));

  // add v4 rule
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRule(ruleV4).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);
  auto rules = nlSock->getAllRules().get().value();
  EXPECT_THAT(rules, Contains(ruleV4));

  // add v6 rule
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRule(ruleV6).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);
  rules = nlSock->getAllRules().get().value();
  EXPECT_THAT(rules, Contains(ruleV6));

  // delete rules
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRule(ruleV4).get());
  EXPECT_EQ(0, nlSock->deleteRule(ruleV6).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 2);
  rules = nlSock->getAllRules().get().value();
  EXPECT_THAT(rules, AllOf(Not(Contains(ruleV4)), Not(Contains(ruleV6))));
  EXPECT_EQ(rules.size(), before.size());
}

/*
 * Validate unicast routes with with 1 push label next-hop, empty gateway
 */
TEST_F(NlMessageFixture, SingleRouteWithLabelNexthopEmptyGateway) {
  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  folly::CIDRNetwork ipPrefix = folly::IPAddress::createNetwork("192.0.2.0/24");

  const auto nexthop = NextHopBuilder()
                           .setIfIndex(ifIndexY)
                           .setLabelAction(openr::thrift::MplsActionCode::PUSH)
                           .setPushLabels({outLabel1})
                           .build();
  const auto route = RouteBuilder()
                         .setDestination(ipPrefix)
                         .addNextHop(nexthop)
                         .setScope(RT_SCOPE_LINK)
                         .setFlags(0)
                         .setProtocolId(3) // boot
                         .setValid(true)
                         .build();

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify getAllRoutes
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

/*
 * Validate unicast routes with with 1 push label next-hop, no multipath
 * attribute, empty gateway
 */
TEST_F(NlMessageFixture, SingleRouteWithSingleMplsNexthop) {
  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  folly::CIDRNetwork ipPrefixV4 =
      folly::IPAddress::createNetwork("192.0.2.0/24");
  folly::CIDRNetwork ipPrefixV6 =
      folly::IPAddress::createNetwork("2001:DB8::/64");

  const auto nexthopV4 =
      NextHopBuilder()
          .setIfIndex(ifIndexY)
          .setLabelAction(openr::thrift::MplsActionCode::PUSH)
          .setPushLabels({outLabel1})
          .build();
  const auto routeV4 = RouteBuilder()
                           .setDestination(ipPrefixV4)
                           .addNextHop(nexthopV4)
                           .setScope(RT_SCOPE_UNIVERSE)
                           .setFlags(0)
                           .setProtocolId(3) // boot
                           .setValid(true)
                           .setMultiPath(false)
                           .build();

  const auto nexthopV6 =
      NextHopBuilder()
          .setIfIndex(ifIndexX)
          .setLabelAction(openr::thrift::MplsActionCode::PUSH)
          .setPushLabels({outLabel2})
          .build();
  const auto routeV6 = RouteBuilder()
                           .setDestination(ipPrefixV6)
                           .addNextHop(nexthopV6)
                           .setScope(RT_SCOPE_UNIVERSE)
                           .setFlags(0)
                           .setProtocolId(3) // boot
                           .setValid(true)
                           .setMultiPath(false)
                           .setPriority(1024)
                           .build();

  // v4 test
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(routeV4).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify getAllRoutes
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, routeV4));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(routeV4).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, routeV4));

  // v6 test
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(routeV6).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify getAllRoutes
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, routeV6));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(routeV6).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, routeV6));
}

class NlMessageFixtureV4OrV6 : public NlMessageFixture,
                               public testing::WithParamInterface<bool> {};

/*
 * Drop route(empty next-hop) programming test
 */
TEST_P(NlMessageFixtureV4OrV6, DropRoute) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  folly::CIDRNetwork network = isV4
      ? folly::IPAddress::createNetwork("192.168.0.11/32")
      : folly::IPAddress::createNetwork("fc00:cafe:4::4/128");
  auto route = buildNullRoute(kRouteProtoId, network);
  auto before = nlSock->getAllRoutes().get().value();

  // Add drop route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  /*
   * Check in Kernel
   * v6 blackhole route has default nexthop point to lo
   * E.g. blackhole 2401:db00:e003:9100:106f::/80 dev lo
   */
  auto after = nlSock->getAllRoutes().get().value();
  EXPECT_EQ(before.size() + 1, after.size());
  bool found = false;
  for (const auto& r : after) {
    if (r.getDestination() == network && r.getProtocolId() == kRouteProtoId &&
        r.getType() == RTN_BLACKHOLE) {
      found =
          (isV4 ? r.getNextHops().size() == 0 : r.getNextHops().size() == 1);
    }
  }
  EXPECT_TRUE(found);

  // Delete the routes
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  after = nlSock->getAllRoutes().get().value();
  EXPECT_EQ(before.size(), after.size());
}

/*
 * Construct INVALID interface address to make sure NetlinkProtocolSocket
 * returns the correct system error code.
 */
TEST_P(NlMessageFixtureV4OrV6, InvalidIfAddress) {
  const bool isV4 = GetParam();

  /*
   * Case 1: Invalid interface address with `AF_UNSPEC`
   * Should be either `AF_INET` or `AF_INET6`
   *
   * ATTN: to test INVALID family, do NOT populate `prefix_`
   * field. Otherwise, it will ignore `setFamily()` and honor
   * `prefix_.first.family()`
   */
  IfAddressBuilder builder;
  auto ifAddr1 = builder.setFamily(AF_UNSPEC).build();
  builder.reset();

  // Case 2: Invalid interface address without `prefix_`
  auto ifAddr2 = builder.setFamily(isV4 ? AF_INET : AF_INET6).build();
  builder.reset();

  // Verify addIfAddress() API failed sanity check
  EXPECT_EQ(EINVAL, nlSock->addIfAddress(ifAddr1).get());
  EXPECT_EQ(EDESTADDRREQ, nlSock->addIfAddress(ifAddr2).get());

  // Verify deleteIfAddress() API failed sanity check
  EXPECT_EQ(EINVAL, nlSock->deleteIfAddress(ifAddr1).get());
  EXPECT_EQ(EDESTADDRREQ, nlSock->deleteIfAddress(ifAddr2).get());
}

/*
 * Add and delete duplicate interface addresses to make sure
 * NetlinkProtocolSocket can take care of duplicate requests
 */
TEST_P(NlMessageFixtureV4OrV6, AddDelDuplicateIfAddress) {
  const bool isV4 = GetParam();

  folly::CIDRNetwork network = isV4
      ? folly::IPAddress::createNetwork("10.0.0.1/32")
      : folly::IPAddress::createNetwork("fc00:cafe:4::4/128");
  IfAddressBuilder builder;

  auto ifAddr = builder.setPrefix(network)
                    .setIfIndex(ifIndexX)
                    .setScope(RT_SCOPE_UNIVERSE)
                    .setValid(true)
                    .build();
  auto ifAddrDup = ifAddr; // NOTE: explicit copy

  auto before = nlSock->getAllIfAddresses().get().value();

  // Add new interface address
  EXPECT_EQ(0, nlSock->addIfAddress(ifAddr).get());
  // Add duplicated address entry. -EEXIST error.
  EXPECT_EQ(-EEXIST, nlSock->addIfAddress(ifAddrDup).get());

  auto after = nlSock->getAllIfAddresses().get().value();
  EXPECT_EQ(before.size() + 1, after.size());

  // Delete interface address
  EXPECT_EQ(0, nlSock->deleteIfAddress(ifAddr).get());
  // Double delete. -EADDRNOTAVAIL error.
  EXPECT_EQ(-EADDRNOTAVAIL, nlSock->deleteIfAddress(ifAddrDup).get());

  auto kernelAddresses = nlSock->getAllIfAddresses().get().value();
  EXPECT_EQ(before.size(), kernelAddresses.size());
}

/*
 * Deleting non-existing routes for v4 or v6
 */
TEST_P(NlMessageFixtureV4OrV6, DeleteNonExistingRoute) {
  const bool isV4 = GetParam();

  folly::CIDRNetwork network = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");
  std::vector<NextHop> path;
  Route route;
  uint32_t ackCount{0};

  path.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrY1V4 : ipAddrY1V6,
      ifIndexY,
      1 /* default weight */));
  route = buildRoute(
      kRouteProtoId, /* proto */
      network, /* prefix */
      std::nullopt, /* mpls label */
      path /* nexthops */);
  ackCount = getAckCount();

  /*
   * Delete non-existing route leads to:
   *  ESRCH: No such process
   */
  EXPECT_EQ(-ESRCH, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_EQ(ackCount + 1, getAckCount());
}

/*
 * Validate unicast route with 1 next-hop and no labels
 */
TEST_P(NlMessageFixtureV4OrV6, RouteWithSingleNextHop) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  folly::CIDRNetwork network = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");
  std::vector<NextHop> paths;

  paths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrX1V4Peer : ipAddrY1V6, /* NH address */
      ifIndexX /* egress interface */));
  auto route = buildRoute(kRouteProtoId, network, std::nullopt, paths);

  // add route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is added
  auto kernelRoutes = isV4 ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
                           : nlSock->getIPv6Routes(kRouteProtoId).get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  // delete route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is deleted
  kernelRoutes = isV4 ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
                      : nlSock->getIPv6Routes(kRouteProtoId).get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

/*
 * Validate unicast routes with multiple next-hops and no labels
 */
TEST_P(NlMessageFixtureV4OrV6, RouteWithMultipleNextHop) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  folly::CIDRNetwork network = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");
  std::vector<NextHop> paths;

  paths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrY1V4 : ipAddrY1V6, /* NH address */
      isV4 ? ifIndexY : ifIndexX /* egress interface */));
  paths.emplace_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrY2V4 : ipAddrY2V6, /* NH address */
      isV4 ? ifIndexY : ifIndexX /* egress interface */));
  auto route = buildRoute(kRouteProtoId, network, std::nullopt, paths);

  // add route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is added
  auto kernelRoutes = isV4 ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
                           : nlSock->getIPv6Routes(kRouteProtoId).get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  // delete route
  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify route is deleted
  kernelRoutes = isV4 ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
                      : nlSock->getIPv6Routes(kRouteProtoId).get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

/*
 * Validate unicast routes with with 1 push label next-hop
 */
TEST_P(NlMessageFixtureV4OrV6, SingleRouteWithLabelNexthop) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  std::vector<NextHop> paths;
  folly::CIDRNetwork ipPrefix = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");

  // create label next hop
  paths.emplace_back(buildNextHop(
      outLabel1, /* push labels */
      std::nullopt, /* swap labels */
      thrift::MplsActionCode::PUSH, /* MPLS action */
      isV4 ? ipAddrY1V4 : ipAddrY1V6, /* gateway */
      isV4 ? ifIndexY : ifIndexX /* ifIndex */));
  auto route = buildRoute(kRouteProtoId, ipPrefix, std::nullopt, paths);

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->addRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify getAllRoutes
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  ackCount = getAckCount();
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());
  EXPECT_EQ(0, getErrorCount());
  EXPECT_GE(getAckCount(), ackCount + 1);

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

/*
 * Add multiple v4/v6 routes with single path label next-hop
 */
TEST_P(NlMessageFixtureV4OrV6, MultipleRoutesWithLabelNexthop) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  uint32_t count{100000};
  const auto routes = isV4 ? buildV4RouteDb(count) : buildV6RouteDb(count);

  // Add routes in bulk
  {
    LOG(INFO) << "Adding " << count << " routes in bulk";
    ackCount = getAckCount();
    std::vector<folly::SemiFuture<int>> futures;
    for (auto& route : routes) {
      futures.emplace_back(nlSock->addRoute(route));
    }
    EXPECT_EQ(
        NetlinkProtocolSocket::collectReturnStatus(std::move(futures)).get(),
        folly::Unit());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + count);

    // Verify route additions
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_EQ(kernelRoutes.size(), routes.size());
    EXPECT_EQ(findRoutesInKernelRoutes(kernelRoutes, routes), count);
  }

  // Delete routes in bulk
  {
    LOG(INFO) << "Deleting " << count << " routes in bulk";
    ackCount = getAckCount();
    std::vector<folly::SemiFuture<int>> futures;
    for (auto& route : routes) {
      futures.emplace_back(nlSock->deleteRoute(route));
    }
    EXPECT_EQ(
        NetlinkProtocolSocket::collectReturnStatus(std::move(futures)).get(),
        folly::Unit());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + count);

    // Verify route deletions
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_EQ(0, kernelRoutes.size());
  }

  // Add routes one by one
  {
    LOG(INFO) << "Adding " << count << " routes one by one";
    ackCount = getAckCount();
    for (const auto& route : routes) {
      EXPECT_EQ(0, nlSock->addRoute(route).get());
    }
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + count);

    // verify route additions
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_EQ(kernelRoutes.size(), routes.size());
    EXPECT_EQ(findRoutesInKernelRoutes(kernelRoutes, routes), count);
  }

  // Delete routes one by one
  {
    LOG(INFO) << "Deleting " << count << " routes one by one";
    ackCount = getAckCount();
    for (const auto& route : routes) {
      EXPECT_EQ(0, nlSock->deleteRoute(route).get());
    }
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + count);

    // verify route deletions
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_EQ(0, kernelRoutes.size());
  }
}

/*
 * Add multiple routes with multiple NHs and verify
 *  - add one route with multiple NHs and verify
 *  - add anothe route with single NH and verify
 *  - delete both routes and verify
 */
TEST_P(NlMessageFixtureV4OrV6, MultiRouteWithMultiNextHops) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  folly::CIDRNetwork network1 = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");
  folly::CIDRNetwork network2 = isV4
      ? folly::IPAddress::createNetwork("20.20.0.0/24")
      : folly::IPAddress::createNetwork("fe00::/64");
  std::vector<NextHop> paths;
  std::vector<Route> routes;

  // build and add one route with multiple NHs
  {
    paths.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        isV4 ? ipAddrY1V4 : ipAddrY1V6, /* NH address */
        isV4 ? ifIndexY : ifIndexX /* interface index */));
    paths.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        isV4 ? ipAddrY2V4 : ipAddrY2V6, /* NH address */
        isV4 ? ifIndexY : ifIndexX /* interface index */));
    routes.emplace_back(
        buildRoute(kRouteProtoId, network1, std::nullopt, paths));

    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(routes.front()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);

    // verify route is added
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, routes.front()));
  }

  // build and add another route with single NH
  {
    paths.pop_back();
    routes.emplace_back(
        buildRoute(kRouteProtoId, network2, std::nullopt, paths));

    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(routes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);

    // verify route is added
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, routes.back()));
  }

  // delete both routes and verify
  {
    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->deleteRoute(routes.front()).get());
    EXPECT_EQ(0, nlSock->deleteRoute(routes.back()).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 2);

    // verify route is deleted
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, routes.front()));
    EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, routes.back()));
  }
}

/*
 * Update nexthop(NH) tests with the following:
 *  - add a route with single NH and verify
 *  - change the route pointing to a different NH and verify
 *  - add both NHs to the same route and verify
 *  - remove one of the NHs and verify
 *  - delete the route and verify
 */
TEST_P(NlMessageFixtureV4OrV6, UpdateNextHop) {
  const bool isV4 = GetParam();

  uint32_t ackCount{0};
  folly::CIDRNetwork network = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");
  std::vector<NextHop> path1, path2;

  /*
   *
   * Step1: add route with single NH
   *
   */
  {
    path1.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        isV4 ? ipAddrY1V4 : ipAddrY1V6, /* NH address */
        isV4 ? ifIndexY : ifIndexX /* egress interface */));
    auto route = buildRoute(kRouteProtoId, network, std::nullopt, path1);

    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(route).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);

    // verify route
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    bool found = false;
    for (auto const& r : kernelRoutes) {
      if (r.getDestination() == network && r.getNextHops().size() == 1 &&
          r.getNextHops().begin()->getGateway() ==
              (isV4 ? ipAddrY1V4 : ipAddrY1V6)) {
        found = true;
      }
    }
    ASSERT_TRUE(found);
  }

  /*
   *
   * Step2: change the same route to point to a different NH
   *
   */
  {
    path2.emplace_back(buildNextHop(
        std::nullopt,
        std::nullopt,
        std::nullopt,
        isV4 ? ipAddrY2V4 : ipAddrY2V6, /* NH address */
        isV4 ? ifIndexY : ifIndexX /* egress interface */));
    auto route = buildRoute(kRouteProtoId, network, std::nullopt, path2);

    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(route).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);

    // verify route
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    bool found = false;
    for (auto const& r : kernelRoutes) {
      if (r.getDestination() == network && r.getNextHops().size() == 1 &&
          r.getNextHops().begin()->getGateway() ==
              (isV4 ? ipAddrY2V4 : ipAddrY2V6)) {
        found = true;
      }
    }
    ASSERT_TRUE(found);
  }

  /*
   *
   * Step3: change the route to point to both NHs
   *
   */
  {
    path1.insert(path1.end(), path2.begin(), path2.end());
    auto route = buildRoute(kRouteProtoId, network, std::nullopt, path1);

    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(route).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);

    // verify route
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    bool found = false;
    for (auto const& r : kernelRoutes) {
      if (r.getDestination() == network && r.getNextHops().size() == 2) {
        found = true;
      }
    }
    ASSERT_TRUE(found);
  }

  /*
   *
   * Step4: remove one of the NHs and verify
   *
   */
  {
    path1.pop_back();
    auto route = buildRoute(kRouteProtoId, network, std::nullopt, path1);

    ackCount = getAckCount();
    EXPECT_EQ(0, nlSock->addRoute(route).get());
    EXPECT_EQ(0, getErrorCount());
    EXPECT_GE(getAckCount(), ackCount + 1);

    // verify route
    auto kernelRoutes = isV4
        ? nlSock->getIPv4Routes(kRouteProtoId).get().value()
        : nlSock->getIPv6Routes(kRouteProtoId).get().value();
    bool found = false;
    for (auto const& r : kernelRoutes) {
      if (r.getDestination() == network && r.getNextHops().size() == 1 &&
          r.getNextHops().begin()->getGateway() ==
              (isV4 ? ipAddrY1V4 : ipAddrY1V6)) {
        found = true;
      }
    }
    ASSERT_TRUE(found);
  }
}

/**
 * Validates the UCMP functionality with single next-hop. The kernel ignore the
 * weight and reports default weight (0 aka 1) as there is no effective UCMP for
 * route with single next-hop
 */
TEST_P(NlMessageFixtureV4OrV6, UcmpSingleNextHop) {
  const bool isV4 = GetParam();

  folly::CIDRNetwork ipPrefix = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");

  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      isV4 ? ipAddrY1V4Peer : ipAddrX1V6,
      ifIndexY,
      3 /* non-default weight */));
  auto route = buildRoute(kRouteProtoId, ipPrefix, std::nullopt, paths);

  // Add route
  EXPECT_EQ(0, nlSock->addRoute(route).get());

  // Create expected route object
  std::vector<NextHop> expectedPaths;
  expectedPaths.push_back(buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      isV4 ? ipAddrY1V4Peer : ipAddrX1V6,
      ifIndexY,
      std::nullopt /* default weight */));
  auto expectedRoute =
      buildRoute(kRouteProtoId, ipPrefix, std::nullopt, expectedPaths);

  /*
   * verify Netlink getAllRoutes for IPv4 nexthops
   * NOTE: Weight is ignored
   */
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, expectedRoute));

  // Delete the route
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, expectedRoute));
}

/**
 * Add multiple next-hops to IP route with different weights. Verify that
 * kernel accepts the route and also report the route back with the same
 * weight numbers.
 *
 * NOTE: Kernel doesn't normalize any weights
 */
TEST_P(NlMessageFixtureV4OrV6, UcmpMultipleNextHops) {
  const bool isV4 = GetParam();

  folly::CIDRNetwork ipPrefix = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");

  // Path contains one MPLS push next-hop and another IP nexthop
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      isV4 ? ipAddrY1V4Peer : ipAddrX1V6,
      ifIndexY,
      3 /* non-default weight */));
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrX1V4Peer : ipAddrY1V6,
      ifIndexX,
      9 /* non-default weight */));
  auto route = buildRoute(kRouteProtoId, ipPrefix, std::nullopt, paths);

  // Add route
  EXPECT_EQ(0, nlSock->addRoute(route).get());

  /*
   * verify Netlink getAllRoutes for IPv4 nexthops
   * NOTE: Weight is reported as it. It is not normalized
   */
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, route));

  // Delete the route
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, route));
}

/**
 * Same as above but now both nexthops have same weight (0 and 1).
 * NOTE: weight=0 and weight=1 are treated same as weight=1
 */
TEST_P(NlMessageFixtureV4OrV6, UcmpMultipleNextHopsDefaultWeight) {
  const bool isV4 = GetParam();

  folly::CIDRNetwork ipPrefix = isV4
      ? folly::IPAddress::createNetwork("10.10.0.0/24")
      : folly::IPAddress::createNetwork("fd00::/64");

  // Path contains one MPLS push next-hop and another IP nexthop
  std::vector<NextHop> paths;
  paths.push_back(buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      isV4 ? ipAddrY1V4Peer : ipAddrX1V6,
      ifIndexY,
      0 /* default-weight */));
  paths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrX1V4Peer : ipAddrY1V6,
      ifIndexX,
      1 /* default weight */));
  auto route = buildRoute(kRouteProtoId, ipPrefix, std::nullopt, paths);

  // Add route
  EXPECT_EQ(0, nlSock->addRoute(route).get());

  // Create expected route. It contains both next-hops with weight=1
  std::vector<NextHop> expectedPaths;
  expectedPaths.push_back(buildNextHop(
      outLabel4,
      std::nullopt,
      thrift::MplsActionCode::PUSH,
      isV4 ? ipAddrY1V4Peer : ipAddrX1V6,
      ifIndexY,
      1 /* default-weight */));
  expectedPaths.push_back(buildNextHop(
      std::nullopt,
      std::nullopt,
      std::nullopt,
      isV4 ? ipAddrX1V4Peer : ipAddrY1V6,
      ifIndexX,
      1 /* default weight */));
  auto expectedRoute =
      buildRoute(kRouteProtoId, ipPrefix, std::nullopt, expectedPaths);

  /*
   * verify Netlink getAllRoutes for IPv4 nexthops
   * NOTE: Weight is reported as it. It is not normalized
   */
  auto kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_TRUE(checkRouteInKernelRoutes(kernelRoutes, expectedRoute));

  // Delete the route
  EXPECT_EQ(0, nlSock->deleteRoute(route).get());

  // verify if route is deleted
  kernelRoutes = nlSock->getAllRoutes().get().value();
  EXPECT_FALSE(checkRouteInKernelRoutes(kernelRoutes, expectedRoute));
}

/*
 * Add 100 IPV4 or IPV6 neighbors and check if getAllNeighbors() API
 * returns all of the neighbors.
 */
TEST_P(NlMessageFixtureV4OrV6, GetAllNeighbors) {
  const bool isV4 = GetParam();

  const int countNeighbors{100};
  const std::string ipStr = isV4 ? "172.8.0." : "face:b00c::";
  for (int i = 0; i < countNeighbors; i++) {
    if (isV4) {
      addV4NeighborEntry(
          kVethNameX, folly::IPAddress{ipStr + std::to_string(i)}, kLinkAddr1);
    } else {
      addV6NeighborEntry(
          kVethNameX, folly::IPAddress{ipStr + std::to_string(i)}, kLinkAddr1);
    }
  }

  int testNeighbors = 0;
  auto neighbors = nlSock->getAllNeighbors().get().value();
  for (const auto& neighbor : neighbors) {
    if (neighbor.getIfIndex() == ifIndexX &&
        neighbor.getDestination().str().find(ipStr) != std::string::npos &&
        neighbor.isReachable()) {
      // Found neighbor on vethTestX
      testNeighbors += 1;
      // Check if neighbor has the correct MAC address
      EXPECT_EQ(kLinkAddr1, neighbor.getLinkAddress());
    }
  }
  EXPECT_EQ(testNeighbors, countNeighbors);
  EXPECT_EQ(0, getErrorCount());

  for (int i = 0; i < countNeighbors; i++) {
    if (isV4) {
      deleteV4NeighborEntry(
          kVethNameX, folly::IPAddress{ipStr + std::to_string(i)}, kLinkAddr1);
    } else {
      deleteV6NeighborEntry(
          kVethNameX, folly::IPAddress{ipStr + std::to_string(i)}, kLinkAddr1);
    }
  }

  // Check no reachable neighbors found on kVethNameX
  testNeighbors = 0;
  neighbors = nlSock->getAllNeighbors().get().value();
  for (const auto& neighbor : neighbors) {
    if (neighbor.getIfIndex() == ifIndexX &&
        neighbor.getDestination().str().find(ipStr) != std::string::npos &&
        neighbor.isReachable()) {
      // Found neighbor on vethTestX
      testNeighbors += 1;
    }
  }
  // All test neighbors are unreachable. Nothing should be returned.
  EXPECT_EQ(testNeighbors, 0);
}

INSTANTIATE_TEST_CASE_P(
    NetlinkProtocolSocket, NlMessageFixtureV4OrV6, ::testing::Bool());

int
main(int argc, char* argv[]) {
  // Parse command line flags
  testing::InitGoogleTest(&argc, argv);
  gflags::ParseCommandLineFlags(&argc, &argv, true);
  google::InitGoogleLogging(argv[0]);
  google::InstallFailureSignalHandler();
  FLAGS_logtostderr = true;

  // Run the tests
  return RUN_ALL_TESTS();
}
