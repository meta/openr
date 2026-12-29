/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

/* ------ WHY WE HAVE 2 VERSIONS OF SAME THRIFT, ONE WITH V2 ? ----------
This file is a duplicate of the original OpenrConfig.thrift file, with all unspecified fields marked as optional.
It has been created to facilitate a migration from Thrift-py to Thrift-python.The reason for this duplication is to address the non-backward
compatible behavior of Thrift-python when handling unset unspecified fields, which differs from Thrift-py.
See post for more details: https://fb.workplace.com/groups/netsystems.users/permalink/26099334936355108/:

Once the migration is complete, the original files will be replaced.(TODO: T223652622)
-------------------------------------------------------- */

namespace cpp2 openr.thrift_v2
namespace go openr.OpenrConfigV2
namespace py openr.OpenrConfigV2
namespace py.asyncio openr.OpenrConfigV2
namespace py3 openr.thrift
namespace wiki Open_Routing.Thrift_APIs.OpenrConfigV2
namespace hack OpenrConfigV2

# There is a difference here between fbcode and configerator paths, one is OSS the other is not
include "configerator/structs/neteng/config/routing_policy_v2.thrift"
include "thrift/annotation/cpp.thrift"
include "thrift/annotation/python.thrift"
include "thrift/annotation/thrift.thrift"

@thrift.AllowLegacyMissingUris
package;

enum PrefixForwardingType {
  /** IP nexthop is used for routing to the prefix. */
  IP = 0,
  /** MPLS label nexthop is used for routing to the prefix. */
  SR_MPLS = 1,
}

enum PrefixForwardingAlgorithm {
  /** Use Shortest path ECMP as prefix forwarding algorithm. */
  SP_ECMP = 0,
  /**
   * Use 2-Shortest-Path Edge Disjoint ECMP as prefix forwarding algorithm. It
   * computes edge disjoint second shortest ECMP paths for each destination
   * prefix. MPLS SR based tunneling is used for forwarding traffic over
   * non-shortest paths. This can be computationally expensive for networks
   * exchanging large number of routes. As per current implementation it will
   * incur one extra SPF run per destination prefix. SR_MPLS must be set if
   * KSP2_ED_ECMP is set.
   */
  KSP2_ED_ECMP = 1,
}

exception ConfigError {
  @thrift.ExceptionMessage
  1: optional string message;
}

struct KvstoreFloodRate {
  1: optional i32 flood_msg_per_sec;
  2: optional i32 flood_msg_burst_size;
}

@cpp.MinimizePadding
struct KvstoreConfig {
  /**
   * Set the TTL (in ms) of a key in the KvStore. For larger networks where
   * burst of updates can be high having high value makes sense. For smaller
   * networks where burst of updates are low, having low value makes more sense.
   */
  1: i32 key_ttl_ms = 300000;
  3: i32 ttl_decrement_ms = 1;

  4: optional KvstoreFloodRate flood_rate;

  /**
   * Sometimes a node maybe a leaf node and have only one path in to network.
   * This node does not require to keep track of the entire topology. In this
   * case, it may be useful to optimize memory by reducing the amount of
   * key/vals tracked by the node. Setting this flag enables key prefix filters
   * defined by key_prefix_filters. A node only tracks keys in kvstore that
   * matches one of the prefixes in key_prefix_filters.
   */
  5: optional bool set_leaf_node;
  /**
   * This comma separated string is used to set the key prefixes when key prefix
   * filter is enabled (See set_leaf_node). It is also set when requesting KEY_DUMP
   * from peer to request keys that match one of these prefixes.
   */
  6: optional list<string> key_prefix_filters;
  7: optional list<string> key_originator_id_filters;
  /**
   * Configurable Initial and Max backoffs for kvstore peer full sync
   */
  8: i32 sync_initial_backoff_ms = 4000;
  9: i32 sync_max_backoff_ms = 256000;

  10: optional i32 self_adjacency_timeout_ms;

  /* configuration of timeout before kvstore considered sync even when no peers learned */
  11: optional i32 kvstore_sync_timeout_ms;

  /**
   * Knob to pre-compress the flood-publication payload once (shared across all
   * peers) instead of leaving per-peer compression to the thrift layer.
   * Optional (no thrift default) so it is not serialized into every generated
   * openr config; the effective default (false) is applied in
   * Config::toThriftKvStoreConfig via value_or(false).
   */
  12: optional bool enable_flood_pub_pre_compression;

  /**
   * Per-area soft budget (bytes) for in-flight flood-publication payloads.
   * Optional (no thrift default) so it is not serialized into every generated
   * openr config; the effective default (Constants::kFloodMemBudgetBytes) is
   * applied in KvStoreParams. Exposed so the budget can be retuned per fleet
   * without a binary push. Example: 134217728 (128 MiB).
   */
  13: optional i64 flood_mem_budget_bytes;

  /**
   * How long (ms) area-level pending flood keys may remain undrained before a
   * lost flood-RPC completion is assumed and the leaked byte budget is
   * reconciled. Optional; the effective default
   * (Constants::kFloodDrainReconcileThreshold) is applied in KvStoreParams.
   * Rejected below 2x the flood RPC timeout (Constants::kServiceProcTimeout),
   * since a shorter threshold trips wedge recovery on RPCs that are still
   * legitimately in flight. Example: 10000 (10s).
   */
  14: optional i64 flood_drain_reconcile_threshold_ms;
}

/*
 * Enum to customize the best route selection algorithm amongst all areas. SHORTEST_DISTANCE is the default algorithm. PER_AREA_SHORTEST_DISTANCE will select both shortest and non shortest distance routes to help form non shortest path LSPs across areas
 */
enum RouteSelectionAlgorithm {
  /*
   * In order of priority, selects the best routes with the best:
   *  1) Path preference
   *  2) Source preference
   *  3) Distance
   *
   *  Default algorithm.
   */
  SHORTEST_DISTANCE = 0,

  /*
   * In order of priority, selects the best routes with the best:
   *  1) Path preference
   *  2) Source preference
   *  3) Best distance for each area
   */
  PER_AREA_SHORTEST_DISTANCE = 2,
}

struct DecisionConfig {
  /** Fast reaction time to update decision SPF upon receiving adj db update
  (in milliseconds). */
  1: i32 debounce_min_ms = 10;
  /** Decision debounce time to update SPF in frequent adj db update
    (in milliseconds). */
  2: i32 debounce_max_ms = 250;
  /** Fast reaction time to save rib policy upon receiving setRibPolicy request
  (in milliseconds). */
  3: i32 save_rib_policy_min_ms = 10000;
  /** Decision time to save rib policy  in frequent setRibPolicy requests
  (in milliseconds). */
  4: i32 save_rib_policy_max_ms = 60000;
  /** After initial KV store sync completes, wait for this timeout. If initial route computation is still blocked when the timeout expires, force initial route computation. */
  5: i32 unblock_initial_routes_ms = 120000;
}

struct InterfaceMetricStatic {
  /**
   * Interface-name regexes this override applies to.
   * Example: ["po3.*", "ethernet1"]
   */
  1: optional list<string> interface_regexes;
  /** Metric to be used for matching interfaces. */
  2: optional i32 metric;
  /**
   * Maximum metric for matching interfaces. When set, the final adjacency
   * metric advertised into KvStore (and hence used by SPF) never exceeds
   * this value, even after various overrides are applied.
   */
  3: optional i32 max_metric;
}

struct LinkMonitorConfig {
  /**
   * When link goes down after being stable/up for long time, then the backoff
   * is applied. If link goes up and down in backoff state then it’s backoff
   * gets doubled (Exponential backoff). Backoff clear timer will start from
   * latest down event. When backoff is cleared then actual status of link is
   * used. If link is up, neighbor discovery is performed. Otherwise, Open/R
   * will wait for the link to come up.
   */
  1: i32 linkflap_initial_backoff_ms = 60000;

  /**
   * This serves two purposes. This is the maximum backoff a link gets penalized
   * with by consecutive flaps. When the first backoff time has passed and the
   * link is in UP state and the next time the link goes down within
   * linkflap_max_backoff_ms, the new backoff becomes double of the previous
   * value. If the link remains stable for linkflap_max_backoff_ms, all of its
   * history is erased and link gets linkflap_initial_backoff_ms next time when
   * it goes down.
   */
  2: i32 linkflap_max_backoff_ms = 300000;

  /**
   * Compute and use RTT of a link as a metric value. If set to false, cost of
   * a link is 1 and cost of a path is hop count.
   */
  3: bool use_rtt_metric = true;

  /**
  * Enable convergence performance measurement for adjacency updates.
  */
  7: bool enable_perf_measurement = true;

  /**
  * Enable storing link events in adjacent database.
  * By default, disable it.
  */
  8: bool enable_link_status_measurement = false;

  /**
   * Static per-interface metric. When set, matching interfaces will use
   * configured metric, even if use_rtt_metric is true.
   */
  9: list<InterfaceMetricStatic> static_interface_metrics = [];
}

struct StepDetectorConfig {
  1: i64 fast_window_size = 10;
  2: i64 slow_window_size = 60;
  3: i32 lower_threshold = 2;
  4: i32 upper_threshold = 5;
  5: i64 ads_threshold = 500;
}

struct SparkConfig {
  1: i32 neighbor_discovery_port = 6666;
  /** How often to send SparkHelloMsg to neighbors. */
  2: i32 hello_time_s = 20;
  /**
   * When interface is detected UP, Open/R can perform fast initial neighbor
   * discovery. Default value is 500 which means neighbor will be discovered
   * within 1s on a link.
   */
  3: i32 fastinit_hello_time_ms = 500;

  /**
   * SparkHeartbeatMsg are used to detect if neighbor is up running when
   * adjacency is established.
   */
  @thrift.DeprecatedUnvalidatedAnnotations{items = {"deprecated": "1"}}
  4: i32 keepalive_time_s = 2;

  /**
   * Expiration time if node does NOT receive ‘keepAlive’ info from neighbor node.
   */
  5: i32 hold_time_s = 30;
  /**
   * Max time in seconds to hold neighbor's adjacency after receiving neighbor
   * restarting message
   */
  6: i32 graceful_restart_time_s = 30;

  7: optional StepDetectorConfig step_detector_conf;

  /**
   * The minimum time that must be elapsed, during Open/R Initialization process,
   * before NEIGHBOR_DISCOVERED signal can be published to LinkMonitor.
   */
  8: i32 min_neighbor_discovery_interval_s = 2;

  /**
   * The max interval, at the expiry of which NEIGHBOR_DISCOVERED signal must be
   * published to LinkMonitor during Open/R Initialization process.
   */
  9: i32 max_neighbor_discovery_interval_s = 15;
}

struct WatchdogConfig {
  /** Watchdog thread healthcheck interval. */
  1: i32 interval_s = 20;
  /** Watchdog thread aliveness threshold. */
  2: i32 thread_timeout_s = 300;
  /**
   * Enforce upper limit on amount of memory in mega-bytes that Open/R process
   * can use. Above this limit watchdog thread will trigger crash. Service can
   * be auto-restarted via system or some kind of service manager. This is very
   * useful to guarantee protocol doesn’t cause trouble to other services on
   * device where it runs and takes care of slow memory leak kind of issues. */
  3: i32 max_memory_mb = 800;
}

struct ThriftServerConfig {
  /**
   * Bind address of thrift server.
   */
  1: string listen_addr = "::";

  /**
   * Port of thrift server.
   */
  2: i32 openr_ctrl_port = 2018;

  /**
   * Knob to enable/disable TLS thrift server.
   */
  3: bool enable_secure_thrift_server = false;

  /**
   * Certificate authority path for verifying peers.
   */
  4: optional string x509_ca_path;

  /**
   * Certificate path for the associated wangle::SSLContextConfig.
   */
  5: optional string x509_cert_path;

  /**
   * The key path for the associated wangle::SSLContextConfig.
   * If unspecified, will use x509_cert_path
   */
  6: optional string x509_key_path;

  /**
   * eccCurveName for the associated wangle::SSLContextConfig
   */
  7: optional string ecc_curve_name;

  /**
   * A comma separated list of strings. Strings are x509 common names to
   * accept SSL connections from. If an empty string is provided, the server
   * will accept connections from any authenticated peer.
   */
  8: optional string acceptable_peers;

  /**
   * TLS ticket seed file path to use for client session resumption.
   */
  9: optional string ticket_seed_path;

  /**
   * Verify type for client when enabling secure server.
   */
  10: optional VerifyClientType verify_client_type;

  /**
   * Knob to enable/disable non-default VRF thrift server.
   */
  11: optional bool enable_non_default_vrf_thrift_server;

  /**
   * Timeout (4 seconds by default) of Cpp2Worker join in Thrift server.
   */
  12: i32 workers_join_timeout = 4;

  /**
   * User specified non-default vrf list to start thrift server from.
   *
   * Attention: this flag will be in use only when
   *  `enable_non_default_vrf_thrift_server = true`
   */
  13: list<string> vrf_names = [];

  /**
   * User specified default vrf name to pivot the thrift server to.
   * This VRF is only used when pivoting back from a non-default VRF
   */
  14: optional string default_vrf_name;

  /**
  * If true, explicitly look for x509_* paths provided in the config first, only when not found
  * fall back to the respective environment variables. If false, only consume x509_* paths provided
  **/

  15: optional bool substitute_x509_paths_from_env;

  /**
   * Optional port used exclusively for Open/R KvStore peer communication.
   * When unset, peers continue using openr_ctrl_port. Example: 2028.
   */
  16: optional i32 kvstore_peer_port;
}

struct MonitorConfig {
  /** Max number for storing recent event logs. */
  1: i32 max_event_log = 100;
  /** If set, will enable Monitor::processEventLog() to submit the event logs. */
  2: bool enable_event_log_submission = true;
}

struct MemoryProfilingConfig {
  /** Knob to enable or disable memory profiling.
      If enabled, it will dump the heap profile every heap_dump_interval_s second. */
  1: bool enable_memory_profiling = false;
  2: i32 heap_dump_interval_s = 300;
}

enum VerifyClientType {
  // Request a cert and verify it. Fail if verification fails or no
  // cert is presented
  ALWAYS = 0,
  // Request a cert from the peer and verify if one is presented.
  // Will fail if verification fails.
  // Do not fail if no cert is presented.
  IF_PRESENTED = 1,
  // No verification is done and no cert is requested.
  DO_NOT_REQUEST = 2,
}

enum VerifyServerType {
  // Server cert will be presented unless anon cipher,
  // Verficiation will happen and a failure will result in termination
  IF_PRESENTED = 0,
  // Server cert will be presented unless anon cipher,
  // Verification will happen but the result will be ignored
  IGNORE_VERIFY_RESULT = 1,
}

struct ThriftClientConfig {
  /** Knob to enable/disable TLS thrift client. */
  1: bool enable_secure_thrift_client = false;
  /** Verify type for server when enabling secure client. */
  2: optional VerifyServerType verify_server_type;
}

@cpp.MinimizePadding
struct OriginatedPrefix {
  1: optional string prefix;

  2: PrefixForwardingType forwardingType = PrefixForwardingType.IP;

  3: PrefixForwardingAlgorithm forwardingAlgorithm = PrefixForwardingAlgorithm.SP_ECMP;

  /**
   * Minimum number of supporting routes to advertise this prefix. Prefix will
   * be advertised/withdrawn when the number of supporting routes change.
   */
  4: i16 minimum_supporting_routes = 0;

  /** If set to true, program the prefix to FIB. */
  5: optional bool install_to_fib;

  6: optional i32 source_preference;

  7: optional i32 path_preference;

  /**
   * Set of tags associated with this route. This is meta-data and intends to be
   * used by Policy. NOTE: There is no ordering on tags.
   */
  @python.DeprecatedSortSetOnSerialize
  8: optional set<string> tags;

  /** To interact with BGP, area prepending is needed. */
  9: optional list<string> area_stack;

  /** Describe the route of this prefix. **/
  10: optional string origination_policy;

  /**
   * If the number of nexthops for this prefix is below a certain threshold,
   * Decision will not program/announce the routes. If this parameter is not
   * set, Decision will not do extra check the number of nexthops.
   */
  11: optional i64 minNexthop;
}

/**
 * The area config specifies the area name, interfaces to perform discovery
 * on, neighbor names to peer with, and interface addresses to redistribute
 *
 * 1) Config specifying patricular interface patterns and all neighbors. Will
 *    perform discovery on interfaces matching any include pattern and no
 *    exclude pattern and peer with any node in this area:
 * ```
 *  config = {
 *    area_id : "MyNetworkArea",
 *    neighbor_regexes : [".*"],
 *    include_interface_regexes : ["ethernet1", "port-channel.*"],
 *    exclude_interface_regexes : ["loopback1"],
 *    redistribute_interface_regexes: ["loopback10"],
 *  }
 * ```
 *
 * 2) Config specifying particular neighbor patterns and all interfaces. Will
 *    perform discovery on all available interfaces and peer with nodes in
 *    this area matching any neighbor pattern:
 * ```
 *  config = {
 *    area_id : "MyNetworkArea",
 *    neighbor_regexes : ["node123", "fsw.*"],
 *    include_interface_regexes : [".*"],
 *    exclude_interface_regexes : [],
 *    redistribute_interface_regexes: ["loopback10"],
 *  }
 * ```
 *
 * 3) Config specifying both. Will perform discovery on interfaces matching
 *    any include pattern and no exclude pattern and peer with nodes in this
 *    area matching any neighbor pattern:
 * ```
 *  config = {
 *    area_id : "MyNetworkArea",
 *    neighbor_regexes : ["node1.*"],
 *    include_interface_regexes : ["loopback0"],
 *    exclude_interface_regexes : ["loopback1"],
 *    redistribute_interface_regexes: ["loopback10"],
 *  }
 * ```
 *
 * 4) Config specifying neither. Will perform discovery on no interfaces and
 *    peer with no nodes:
 * ```
 *  config = {
 *    area_id : "MyNetworkArea",
 *    neighbor_regexes : [],
 *    include_interface_regexes : [],
 *    exclude_interface_regexes : [],
 *    redistribute_interface_regexes: ["loopback10"],
 *  }
 * ```
 *
 */

@cpp.MinimizePadding
struct AreaConfig {
  1: optional string area_id;
  3: optional list<string> neighbor_regexes;
  4: optional list<string> include_interface_regexes;
  5: optional list<string> exclude_interface_regexes;

  /**
   * Comma-separated list of interface regexes whose addresses will be
   * advertised to this area
   */
  6: optional list<string> redistribute_interface_regexes;

  /**
   * Area import policy, applied when a route enters this area
   */
  7: optional string import_policy_name;

  /**
   * If true, this area is instantiated per-region (e.g., FAN areas where
   * FX peers with devices in multiple regions). Coop uses this to generate
   * per-region area_ids for multi-region peering.
   */
  8: optional bool per_region;

  /**
   * If true, the base metric of each adjacency in this area comes from the
   * provided one-way latency of its interface. Requires
   * link_monitor_config.use_rtt_metric = false: Open/R rejects the config at
   * startup if both are true.
   * Example: true on the RB_RB_PLANE area of an activated plane.
   */
  9: optional bool use_latency_metric;

  /**
   * [Soft-Drain]
   *
   * Soft-drained node increment for this area. When set, it replaces the
   * node-wide softdrained_node_increment in this area. Must be > 0: Open/R
   * rejects the config at startup if the value is 0 or less.
   * Example: 100000 on the RB_RB_PLANE area.
   */
  10: optional i32 softdrained_node_increment;
}

@cpp.MinimizePadding
struct FabricConfig {
  /**
  * Name of the fabric.
  */
  1: string fabric_name = "";
  /**
  * Prefixes to advertise from the fabric.
  */
  2: list<string> fabric_prefixes = [];
  /**
   * Pattern to match fabric leaf node names.
  */
  3: list<string> fabric_leaf_regexes = [];
  /**
   * Pattern to match fabric spine node names.
  */
  4: list<string> fabric_spine_regexes = [];
  /**
   * Pattern to match fabric control node names.
  */
  5: list<string> fabric_control_regexes = [];
  /**
   * Pattern to match fabric internal interface names.
  */
  6: list<string> fabric_interface_regexes = [];
}

@thrift.ReserveIds{ids = [90, 91]}
@cpp.MinimizePadding
struct OpenrConfig {
  1: optional string node_name;
  3: list<AreaConfig> areas = [];

  /** Thrift Server - Bind dddress */
  4: string listen_addr = "::";
  /** Thrift Server - Port */
  5: i32 openr_ctrl_port = 2018;

  /** If set to true, Open/R will not try to program routes. */
  6: optional bool dryrun;
  /**
   * Open/R supports v4 as well but it needs to be turned on explicitly. When
   * enabled, it is expected that each interface has a v4 address configured for
   * link-local transport and that the v4/v6 topologies are congruent -- unless
   * `v4_over_v6_nexthop` (RFC5549) is set, in which case an interface may be
   * v6-only and its v4 address is optional.
   */
  7: optional bool enable_v4;
  /**
   * Knob to enable/disable default implementation of FibService that comes
   * along with Open/R for Linux platform. If you want to run your own FIB
   * service then disable this option.
   */
  8: optional bool enable_netlink_fib_handler;

  11: PrefixForwardingType prefix_forwarding_type = PrefixForwardingType.IP;
  12: PrefixForwardingAlgorithm prefix_forwarding_algorithm = PrefixForwardingAlgorithm.SP_ECMP;

  /**
   * Enables segment routing feature. Currently, it only elects node/adjacency labels.
   */
  13: optional bool enable_segment_routing;

  # Config for different modules
  15: optional KvstoreConfig kvstore_config;
  16: optional LinkMonitorConfig link_monitor_config;
  17: optional SparkConfig spark_config;

  /**
   * Enable watchdog thread to periodically check aliveness counters from each
   * Open/R thread, if unhealthy thread is detected, force crash Open/R.
   */
  18: optional bool enable_watchdog;
  19: optional WatchdogConfig watchdog_config;

  /** TCP port on which FibService will be listening. */
  23: optional i32 fib_port;

  /**
   * Enables `RibPolicy` for computed routes. This knob allows thrift APIs to
   * set/get `RibPolicy` in Decision module. For more information refer to
   * `struct RibPolicy` in OpenrCtrl.thrift.
   */
  24: bool enable_rib_policy = 0;

  /** Config for monitor module. */
  25: optional MonitorConfig monitor_config;

  /**
   * RFC5549 -- IPv4 reachability over IPv6 nexthop. Also relaxes the
   * per-interface v4-address requirement of `enable_v4`: a v6-only interface
   * can still form an adjacency while v4 is enabled.
   */
  28: optional bool v4_over_v6_nexthop;

  /**
   * Config for `decision` module
   */
  29: optional DecisionConfig decision_config;

  /**
   * Mark control plane traffic with specified IP-TOS value.
   * Valid range (0, 256) for making.
   * Set this to 0 if you don't want to mark packets.
   */
  30: optional i32 ip_tos;

  /**
   * V4/V6 prefixes to be originated.
   */
  31: optional list<OriginatedPrefix> originated_prefixes;

  /**
   * area policy definitions
   */
  32: optional routing_policy_v2.PolicyConfig area_policies;

  /**
   * Config for thrift server.
   */
  33: optional ThriftServerConfig thrift_server;

  /**
   * Config for thrift client. If no config provided,
   * go with non-secure client connenction.
   */
  34: optional ThriftClientConfig thrift_client;

  /**
  * [Hard-Drain]
  *
  * If set, will assume node is drained if no drain state
  * is found in the persistent store.
  */
  35: bool assume_drained = true;

  /**
  * [Hard-Drain]
  *
  * Set the file path for undrained_flag. If the file undrained_flag
  * found, will set assume_drained to false.
  */
  36: optional string undrained_flag_path;

  /**
  * File path where to persist internal state across restart.
  */
  37: string persistent_config_store_path = "/tmp/openr_persistent_config_store.bin";

  /**
  * Config for periodically dumping the heap memory profile of Open/R process.
  */
  38: optional MemoryProfilingConfig memory_profiling_config;

  /**
  * [Soft-Drain]
  *
  * Set the file path for softdrained_flag. If the file flag is set. Open/R
  * will be set SOFT_DRAINED.
  */
  39: bool enable_soft_drain = true;

  /**
  * [Soft-Drain]
  *
  * Set the default value for soft-drained node increment. Can be adjusted
  * accordingly in case we choose different types of adj metric and different
  * size of the network.
  */
  40: i64 softdrained_node_increment = 100;

  /**
   * Enable best route selection based on PrefixMetrics.
   * TODO: It is temporary & will go away once new prefix metrics is rolled out
   */
  51: bool enable_best_route_selection = 0;

  /**
   * [TO BE DEPRECATED]
   * Maximum hold time for synchronizing the adjacencies in KvStore after
   * service starts up. We expect all the adjacencies to be fully established
   * within hold time after Open/R starts LinkMonitor. LinkMonitor
   * can choose to synchronize adjacencies as soon as it receives all expected
   * established KvStore Peer Sync Events.
   */
  55: i32 adj_hold_time_s = 4;

  /**
   * Delay in milliseconds for route deletion. Route withdrawal would not get
   * impacted. This delay would provide remote nodes some time to process
   * route withdrawal and converge (e.g. next-hop group shrink), while still
   * keeping the forwarding state intact for specified duration. Value of 0ms
   * will disable route deletion.
   */
  60: i32 route_delete_delay_ms = 1000;

  /**
   * Enable FSDB subscription to detect a neighbor down event, in case
   * such event is undetectable through interface change
   * Current use case: detecting LAG down
   */
  105: bool enable_neighbor_monitor = false;

  /**
   * This flag indicates if we want to clear fib routes programmed by previous
   * incarnation. This is recommended to use in rollback scenario to clear all
   * routes previously programmed.
   */
  106: bool enable_clear_fib_state = false;
  /**
 * ATTN: All of the temp config knobs serving for gradual rollout purpose use
 * id range of 200 - 300
 */

  /**
   * This flag indicates to enable OpenR initialization improvements
   * Initialization improvements are disabled by default
   * Initialization improvements influence following,
   *
   * - LinkMonitor to advertise adjacencies as soon KvStore peers are synced
   *   instead of waiting till hold timer expired. When this flag is enabled
   *   value of adj_hold_time_s is not relevant and will be ignored
   *
   * - Decision module to build routes only after both KvStore synced and
   *   self Adjacencies synced signals are received from kvstore module
   */
  201: optional bool enable_init_optimization;

  /**
  * When non-empty, indicates this node is part of a fabric.
  */
  202: optional FabricConfig fabric_config;

  /**
   * Kill-switch to DISABLE the push-time coalescing of Decision->Fib route
   * updates (see DecisionRouteUpdate::mergeInPlace and the routeUpdatesQueue
   * Fib-reader coalescer wired in Main.cpp). Coalescing bounds the
   * routeUpdatesQueue backlog (and openr memory) under sustained route churn
   * and is ON by default. Optional (no thrift default) so it is not serialized
   * into every generated config; when unset the effective value is false
   * (coalescing enabled). Set this true for per-scope (configerator)
   * blast-radius control to turn coalescing off for a specific scope.
   */
  203: optional bool disable_fib_route_update_coalescing;

  /**
   * Enable push-time coalescing (state suppression) on Open/R's inter-module
   * queues, so a slow reader cannot let its backlog -- and thus openr memory --
   * grow without bound under sustained route churn. This gates the
   * PrefixManager reader of the Fib-produced fibRouteUpdatesQueue,
   * the KvStore request queue, and the LinkMonitor-produced
   * prefixUpdatesQueue.
   *
   * Optional (no thrift default) so it is not serialized into every generated
   * openr config; the effective default (false) is applied in
   * Config::isQueueCoalescingEnabled via value_or(false). Set this true for
   * per-scope (configerator) rollout, and unset/false to roll back.
   */
  204: optional bool enable_openr_queue_coalescing;

  /**
   * Enable the Open/R health validator and its control-service report. This is
   * optional so existing generated configurations remain unchanged; unset and
   * false both preserve the disabled rollout default.
   */
  205: optional bool enable_health_validator;

  /**
   * Bound the OpenrCtrl Thrift server on openr_ctrl_port (2018): cap
   * connections, in-flight requests and buffered egress bytes, and set a
   * socket-write timeout. Applies to both the default-VRF and the
   * non-default-VRF server; never to the KvStore peer server on
   * kvstore_peer_port.
   * Also bounds FIB stream queues and the FIB-to-control-handler reader.
   * FIB reader overflow fails affected streams; clients must resubscribe
   * with a fresh snapshot. FIB deltas are never merged for streaming.
   *
   * Optional (no thrift default) so it is not serialized into every generated
   * openr config; the effective default (false) is applied in
   * Config::isCtrlThriftServerLimitsEnabled via value_or(false). Set this true
   * for per-scope (configerator) rollout, and unset/false to roll back.
   */
  206: optional bool enable_ctrl_thrift_server_limits;
}
