/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

#pragma once

#include <netinet/in.h>

#include <optional>
#include <string>
#include <vector>

struct ifaddrs;

namespace openr {

/*
 * Generic host network-interface helpers. Stateless free functions; the
 * resolve/lookup ones wrap syscalls, the others are pure.
 */

/*
 * Resolve an interface name to its ifIndex via if_nametoindex(). Returns -1 on
 * failure (logs the errno).
 */
int resolveIfIndex(const std::string& ifName);

/*
 * EUI-64 (auto-generated) link-local addresses carry 0xff 0xfe at bytes 11-12
 * of the address. Returns true for such addresses.
 */
bool isEui64LinkLocal(const struct in6_addr& addr);

/*
 * Look up all link-local IPv6 addresses on an interface via getifaddrs().
 * Configured (non-EUI-64) addresses are returned first so the caller can prefer
 * them over auto-generated ones.
 */
std::vector<std::string> lookupLinkLocalAddrs(const std::string& ifName);

/*
 * Derive the IPv4 address from a VLAN-suffixed interface name (e.g. "eth0.3"
 * -> "10.0.3.1"), matching setup_vlans.sh's scheme. Returns "0.0.0.0" if the
 * name has no numeric VLAN suffix.
 */
std::string ipv4FromVlanIfName(const std::string& ifName);

/*
 * First IPv4 address of `ifName` in a getifaddrs() list, in list order (the
 * order the addresses were added). Labelled secondaries such as "eth0:1" carry
 * their own name and do not match. Pure, for testing the filtering.
 */
std::optional<std::string> firstIpv4Addr(
    const struct ifaddrs* list, const std::string& ifName);

/*
 * firstIpv4Addr() over the host's getifaddrs(). Returns std::nullopt if the
 * interface has no IPv4 address, or if getifaddrs() fails (logged).
 */
std::optional<std::string> lookupIpv4Addr(const std::string& ifName);

/*
 * IPv4 address a simulated neighbor on `ifName` advertises as its Spark
 * transport address. Prefers the interface's configured address, as a real
 * neighbor would; otherwise falls back to ipv4FromVlanIfName(). A DUT with
 * enable_v4 rejects a neighbor whose address is outside the link's subnet,
 * which "0.0.0.0" always is. E.g.:
 *   ("po100", "10.1.2.3")    -> "10.1.2.3"
 *   ("eth0.3", std::nullopt) -> "10.0.3.1"
 *   ("po100", std::nullopt)  -> "0.0.0.0"
 */
std::string neighborIpv4Addr(
    const std::string& ifName,
    const std::optional<std::string>& configuredAddr);

/*
 * neighborIpv4Addr() for a local interface, logging the result: INFO for an
 * address, WARN for "0.0.0.0".
 */
std::string resolveNeighborIpv4Addr(const std::string& ifName);

} // namespace openr
