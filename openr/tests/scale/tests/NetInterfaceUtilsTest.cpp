/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netinet/in.h>
#include <sys/socket.h>

#include <deque>
#include <string>

#include <gtest/gtest.h>

#include <openr/tests/scale/NetInterfaceUtils.h>

namespace openr {

namespace {

/*
 * Build an in6_addr from a fe80:: link-local with the given bytes 11 and 12
 * (the EUI-64 marker bytes are 0xff 0xfe).
 */
struct in6_addr
makeAddr(uint8_t byte11, uint8_t byte12) {
  struct in6_addr addr{};
  addr.s6_addr[0] = 0xfe;
  addr.s6_addr[1] = 0x80;
  addr.s6_addr[11] = byte11;
  addr.s6_addr[12] = byte12;
  return addr;
}

/*
 * Hand-built getifaddrs() list for testing the filtering. Nodes, names and
 * addresses live in deques so their addresses stay valid while it grows.
 */
class IfaddrsList {
 public:
  IfaddrsList&
  add(const std::string& name, int family, const std::string& addr) {
    names_.push_back(name);
    struct ifaddrs node{};
    node.ifa_name = names_.back().data();
    if (family != AF_UNSPEC) {
      addrs_.emplace_back();
      auto* storage = &addrs_.back();
      if (family == AF_INET) {
        auto* sin = reinterpret_cast<struct sockaddr_in*>(storage);
        sin->sin_family = AF_INET;
        inet_pton(AF_INET, addr.c_str(), &sin->sin_addr);
      } else {
        auto* sin6 = reinterpret_cast<struct sockaddr_in6*>(storage);
        sin6->sin6_family = AF_INET6;
        inet_pton(AF_INET6, addr.c_str(), &sin6->sin6_addr);
      }
      node.ifa_addr = reinterpret_cast<struct sockaddr*>(storage);
    }
    nodes_.push_back(node);
    return *this;
  }

  const struct ifaddrs*
  head() {
    for (size_t i = 0; i + 1 < nodes_.size(); ++i) {
      nodes_[i].ifa_next = &nodes_[i + 1];
    }
    return nodes_.empty() ? nullptr : &nodes_.front();
  }

 private:
  std::deque<std::string> names_;
  std::deque<struct sockaddr_storage> addrs_;
  std::deque<struct ifaddrs> nodes_;
};

} // namespace

TEST(NetInterfaceUtilsTest, Eui64LinkLocalDetectedByFffeMarker) {
  EXPECT_TRUE(isEui64LinkLocal(makeAddr(0xff, 0xfe)));
}

TEST(NetInterfaceUtilsTest, ConfiguredAddressIsNotEui64) {
  // A manually-configured link-local (e.g. fe80::1) lacks the 0xff 0xfe marker.
  EXPECT_FALSE(isEui64LinkLocal(makeAddr(0x00, 0x01)));
  EXPECT_FALSE(isEui64LinkLocal(makeAddr(0xff, 0x00)));
  EXPECT_FALSE(isEui64LinkLocal(makeAddr(0x00, 0xfe)));
}

TEST(NetInterfaceUtilsTest, Ipv4FromVlanIfNameMapsSuffixToOctets) {
  // vlanId 3 -> 10.(3/256).(3%256).1 = 10.0.3.1
  EXPECT_EQ(ipv4FromVlanIfName("eth0.3"), "10.0.3.1");
}

TEST(NetInterfaceUtilsTest, Ipv4FromVlanIfNameHandlesLargeVlanId) {
  // vlanId 300 -> 10.(300/256).(300%256).1 = 10.1.44.1
  EXPECT_EQ(ipv4FromVlanIfName("eth0.300"), "10.1.44.1");
}

TEST(NetInterfaceUtilsTest, Ipv4FromVlanIfNameUsesLastDotSegment) {
  // Only the final dotted segment is the VLAN id.
  EXPECT_EQ(ipv4FromVlanIfName("eth1.2.5"), "10.0.5.1");
}

TEST(NetInterfaceUtilsTest, Ipv4FromVlanIfNameNoSuffixReturnsZero) {
  EXPECT_EQ(ipv4FromVlanIfName("eth0"), "0.0.0.0");
}

TEST(NetInterfaceUtilsTest, Ipv4FromVlanIfNameNonNumericSuffixReturnsZero) {
  EXPECT_EQ(ipv4FromVlanIfName("eth0.vlan"), "0.0.0.0");
}

TEST(NetInterfaceUtilsTest, FirstIpv4AddrSkipsOtherFamiliesAndInterfaces) {
  IfaddrsList list;
  list.add("po100", AF_UNSPEC, "")
      .add("po100", AF_INET6, "fe80::1")
      .add("po101", AF_INET, "10.9.9.9")
      .add("po100", AF_INET, "10.1.2.3");
  EXPECT_EQ(firstIpv4Addr(list.head(), "po100"), "10.1.2.3");
}

TEST(NetInterfaceUtilsTest, FirstIpv4AddrReturnsFirstOfSeveral) {
  IfaddrsList list;
  list.add("po100", AF_INET, "10.1.2.3").add("po100", AF_INET, "192.0.2.1");
  EXPECT_EQ(firstIpv4Addr(list.head(), "po100"), "10.1.2.3");
}

TEST(NetInterfaceUtilsTest, FirstIpv4AddrWithoutMatchReturnsNullopt) {
  IfaddrsList list;
  list.add("po100", AF_INET6, "fe80::1").add("po100:1", AF_INET, "10.1.2.3");
  EXPECT_EQ(firstIpv4Addr(list.head(), "po100"), std::nullopt);
  EXPECT_EQ(firstIpv4Addr(nullptr, "po100"), std::nullopt);
}

TEST(NetInterfaceUtilsTest, NeighborIpv4AddrPrefersConfiguredAddress) {
  // A bare interface advertises its own address instead of "0.0.0.0".
  EXPECT_EQ(neighborIpv4Addr("po100", "10.1.2.3"), "10.1.2.3");
  EXPECT_EQ(neighborIpv4Addr("eth0.3", std::nullopt), "10.0.3.1");
  EXPECT_EQ(neighborIpv4Addr("po100", std::nullopt), "0.0.0.0");
}

TEST(NetInterfaceUtilsTest, LookupIpv4AddrOnUnknownInterfaceReturnsNullopt) {
  EXPECT_EQ(lookupIpv4Addr("taac-no-such-if0"), std::nullopt);
}

} // namespace openr
