/*
 * Copyright (c) Meta Platforms, Inc. and affiliates.
 *
 * This source code is licensed under the MIT license found in the
 * LICENSE file in the root directory of this source tree.
 */

package "meta.com/openr/tests/scale"

include "openr/if/KvStore.thrift"
include "openr/if/Network.thrift"
include "openr/if/OpenrCtrl.thrift"
include "openr/if/Types.thrift"
include "thrift/annotation/thrift.thrift"

namespace cpp2 openr.thrift
namespace py3 openr.tests.scale

struct DutConnection {
  1: optional string host;
  2: i32 port = 2018;
}

enum DutRole {
  SPINE = 1,
  LEAF = 2,
}

struct TopologyConfig {
  1: string type = "bbf-simple"; // "bbf-simple" | "bbf-full"
  2: optional DutRole dutRole;
  3: optional i32 numSpines;
  4: optional i32 numLeaves;
  5: optional i32 numSuperSpines;
  6: optional i32 numPods;
  7: optional i32 numSites;
  8: optional i32 numPrefixesPerNode;
  9: optional i32 ecmpWidth;
  // Multi-area: one area name per area. With >= 2 names the base topology is
  // replicated into each named area (self-consistent per area) and the DUT is
  // patched into all of them as an ABR. Unset / empty / a single name keeps the
  // legacy single-area behavior (default area "0").
  10: optional list<string> areas;
  // Derive each node's advertised prefixes from (prefixSeed, nodeName, index)
  // instead of drawing them at random, so an off-box tool can compute the same
  // prefix key names from the topology fields alone, and so re-injecting with
  // the same seed overwrites the previous run's keys instead of adding a fresh
  // disjoint set. Unset or 0 = random prefixes (the historical behaviour).
  11: optional i64 prefixSeed;
}

// TLS for the per-neighbor FakeKvStore servers. An Open/R DUT whose KvStore
// peers use only TLS needs it. Example (the Open/R files on an FBOSS switch):
//   certPath: "/var/facebook/x509_svc/openr_server.pem"
//   caPath: "/var/facebook/rootcanal/ca.pem"
struct FakeKvStoreTlsConfig {
  // Server certificate (PEM).
  1: string certPath;
  // Private key (PEM). Empty = the key is in certPath.
  2: string keyPath;
  // CA bundle (PEM) that verifies the DUT's client certificate. The servers
  // require a client certificate.
  3: string caPath;
  4: string eccCurveName = "prime256v1";
}

struct InjectionConfig {
  1: optional bool injectTopology;
  2: optional bool simulateNeighbors;
  3: optional bool enableFakeKvStore;
  // Unset = daemon allocates from its own pool (see --fake_kvstore_base_port).
  4: optional i32 fakeKvStoreBasePort;
  // Unset = disabled (no extra fake keys injected per node).
  5: optional i32 numFakeKeysPerNode;
  6: optional i32 fakeKeyVersionBumpIntervalSec;
  // Required when simulateNeighbors is true.
  7: optional list<string> interfaces;
  // Unset = the FakeKvStore servers use plaintext.
  8: optional FakeKvStoreTlsConfig fakeKvStoreTls;
}

struct ScaleTestConfig {
  1: DutConnection dut;
  2: TopologyConfig topology;
  3: InjectionConfig injection;
}

struct LinkRef {
  1: string localNode;
  2: string remoteNode;
  // Exact-link RPCs require either endpoint's interface. Both, when set, must
  // identify the same link. Status includes interfaces for a partially down
  // node pair. When all its links are down it returns the legacy node pair.
  3: optional string localIfName;
  4: optional string remoteIfName;
}

// Controls apply to both periodic packets and replies from one simulated peer.
struct SparkPacketControl {
  1: optional bool enabled;
  // Drop this many otherwise enabled sends. Zero clears the pending drops.
  2: optional i32 dropNext;
}

// Each set field changes one control. Omitted fields keep their current value.
struct SparkPeerControls {
  1: optional SparkPacketControl hello;
  2: optional SparkPacketControl handshake;
  3: optional SparkPacketControl heartbeat;
  4: optional i32 holdTimeMs;
  5: optional i32 gracefulRestartTimeMs;
  6: optional i32 helloIntervalMs;
  7: optional i32 heartbeatIntervalMs;
  8: optional bool holdAdjacency;
  // Change the advertised address in subsequent handshakes.
  9: optional string transportAddressV4;
  10: optional string transportAddressV6;
  11: optional bool receiveEnabled;
  // Add delay at the tester boundary. Zero disables the extra delay.
  12: optional i32 sendDelayMs;
  13: optional i32 receiveDelayMs;
}

// One simulated Spark neighbor's status.
struct SparkNeighborState {
  1: string name;
  2: string state; // SparkNeighState enum name (e.g. "ESTABLISHED")
  3: string dutNode; // DUT node name learned from the DUT's packets
  4: bool failed; // true if the neighbor was failed via downNode/downLink
}

// Aggregate SparkFaker packet stats plus the per-neighbor table. All counters
// are zero and neighbors empty when simulateNeighbors=false for the session.
struct NeighborStats {
  1: i64 hellosSent;
  2: i64 hellosReceived;
  3: i64 handshakesSent;
  4: i64 handshakesReceived;
  5: i64 heartbeatsSent;
  6: i64 heartbeatsReceived;
  7: i64 parseErrors;
  8: i32 neighborsEstablished;
  9: i32 totalNeighbors;
  10: list<SparkNeighborState> neighbors;
}

// Counts from the DUT's currently computed route database, used to confirm the
// DUT converged after topology injection.
struct RouteCounts {
  1: i64 unicastRoutes;
  2: i64 mplsRoutes;
}

struct TestStatus {
  // True iff a session is active (between startTest and stopTest).
  1: bool running;
  // The config the active session was started with. Unset when !running.
  2: optional ScaleTestConfig activeConfig;
  // Names of nodes currently downed via downNode().
  3: list<string> downedNodes;
  // Links currently downed via downLink() (and not subsumed by a downed node).
  4: list<LinkRef> downedLinks;
  // True iff the injector's underlying thrift channel to the DUT is connected.
  5: bool dutConnected;
  // Seconds since the active session started. Unset when !running.
  6: optional i64 elapsedSec;
  // Number of simulated Spark neighbors the active session is driving.
  // Unset when !running or when simulateNeighbors=false.
  7: optional i32 neighborCount;
}

/*
 * Stream test clients on the DUT control port. Pollers and subscribers
 * without a connectionGroup each open a separate connection.
 */

enum StreamSubscriberKind {
  KVSTORE = 0,
  FIB = 1,
  FIB_DETAIL = 2,
}

// Identical subscribers on the selected Open/R RPC.
struct StreamSubscriberGroup {
  1: i32 count = 1;
  // KeyDumpParams.keys, e.g. ["adj:", "prefix:"]. Empty = all keys.
  2: list<string> keyPrefixes;
  // selectAreas, e.g. ["0"]. Empty = all areas.
  3: set<string> areas;
  // KeyDumpParams.senderId. "{id}" becomes the subscriber id, e.g.
  // "scale-{id}" gives scale-0, scale-1. Unset = no senderId.
  4: optional string senderId;
  5: bool ignoreTtl = true;
  // Wait after each message before the next read, in ms.
  6: i32 readDelayMs = 0;
  // Client stream buffer in messages: the credits granted at subscription
  // (Thrift chunk buffer size). 0 = no credit until the first read.
  7: i32 bufferSize = 100;
  // Wait before a new subscription after a stream end or a failed
  // subscribe, in ms. Negative = no new subscription.
  8: i32 reconnectDelayMs = 2000;
  // Start without reads, as StreamSubscriberChange.stalled.
  9: bool stalled = false;
  // KeyDumpParams.originatorIds and oper combine with keyPrefixes.
  // Unset filterOperator uses the DUT's default.
  10: set<string> originatorIds;
  11: optional KvStore.FilterOperator filterOperator;
  // Keep key metadata and omit application payloads from both responses.
  12: bool doNotPublishValue = false;
  // Retain the first successful snapshot, including an empty snapshot.
  // Up to 16 subscribers can capture. Each can retain up to 64 publications,
  // 1024 keys (including expired keys), and 1 MiB in Compact serialized size.
  13: bool captureInitialSnapshot = false;
  // Share one connection among subscribers with the same nonempty name.
  14: optional string connectionGroup;
  // Wait for explicit recovery on the retained channel after overflow.
  15: bool retainConnectionOnOverflow = false;
  16: StreamSubscriberKind kind = StreamSubscriberKind.KVSTORE;
}

// Identical pollers on getKvStoreKeyValsFilteredArea.
struct StreamPollerGroup {
  1: i32 count = 1;
  // KeyDumpParams.keys. Empty = all keys.
  2: list<string> keyPrefixes;
  3: string area = "0";
  // Wait between the end of one poll and the next, in ms.
  4: i32 intervalMs = 1000;
  // KeyDumpParams.senderId, as StreamSubscriberGroup.senderId.
  5: optional string senderId;
}

// Subscriber ids number the subscribers of all groups from 0 in config
// order; poller ids do the same for pollers.
struct StreamClientsConfig {
  1: list<StreamSubscriberGroup> subscribers;
  2: list<StreamPollerGroup> pollers;
  /*
   * DUT control port, e.g. {host: "::1", port: 2018}. The clients need no
   * running Open/R: each connection attempt resolves the host again, and a
   * failed attempt ends with CONNECTION and waits for the next one.
   * startStreamClients replaces an unset host with the DUT of the active
   * session.
   */
  3: DutConnection dut;
}

// Change to running subscribers. Unset fields keep their value.
struct StreamSubscriberChange {
  // Empty = all subscribers.
  1: list<i32> ids;
  2: optional i32 readDelayMs;
  // true: stop reading, so the client grants no credit. false: read again.
  3: optional bool stalled;
  // Applies from the next subscription.
  4: optional i32 bufferSize;
  // Cancel the current stream and subscribe again without the reconnect
  // delay.
  5: bool reconnect = false;
  // Both operations require one explicit subscriber id.
  6: bool cancel = false;
  7: bool recoverOnSameConnection = false;
}

enum StreamEndReason {
  NONE = 0,
  // Subscribe RPC rejected by the DUT admission check.
  LOADSHEDDING = 1,
  // DUT closed the stream at its per-stream queue limit.
  OVERFLOW = 2,
  // DUT closed the stream at its total stream budget.
  BUDGET = 3,
  // Thrift cancelled the stream: no client credit for streamExpireTime.
  CREDIT_TIMEOUT = 4,
  // DUT handler shutdown ("publisher terminated").
  SHUTDOWN = 5,
  // Connection failure or closure.
  CONNECTION = 6,
  // DUT completed the stream without error.
  COMPLETED = 7,
  // This client cancelled the stream: reconnect or stop.
  CLIENT_CANCEL = 8,
  OTHER = 99,
}

enum StreamSubscriberState {
  CONNECTING = 0,
  STREAMING = 1,
  STALLED = 2,
  // Waiting for the reconnect delay.
  WAITING = 3,
  STOPPED = 4,
  AWAITING_RECOVERY = 5,
}

// Byte counts are the Thrift Compact size estimates (serializedSizeZC) that
// Open/R uses for its stream limits.
struct StreamSubscriberStats {
  1: i32 id;
  2: StreamSubscriberState state;
  3: i32 readDelayMs;
  4: i32 bufferSize;
  5: bool stalled;
  // Subscribe RPCs sent, and the ones that returned a snapshot.
  6: i32 subscribeAttempts;
  7: i32 subscriptions;
  // Subscribe attempts after the first one.
  8: i32 reconnects;
  // Last snapshot: all areas, and the subscribe RPC latency.
  9: i64 snapshotBytes;
  10: i64 snapshotKeys;
  11: i64 snapshotLatencyMs;
  // Stream messages over all subscriptions; keys count keyVals and
  // expiredKeys.
  12: i64 messagesReceived;
  13: i64 bytesReceived;
  14: i64 keysReceived;
  15: StreamEndReason lastEndReason;
  16: string lastError;
  // Number of subscriptions and subscribe attempts per end reason.
  17: map<StreamEndReason, i32> endReasons;
  18: StreamSubscriberKind kind = StreamSubscriberKind.KVSTORE;
}

struct StreamPollerStats {
  1: i32 id;
  2: i64 polls;
  3: i64 errors;
  4: i64 lastBytes;
  5: i64 lastKeys;
  6: i64 lastLatencyMs;
  7: i64 maxLatencyMs;
  8: string lastError;
}

struct StreamClientsStats {
  1: bool running;
  2: list<StreamSubscriberStats> subscribers;
  3: list<StreamPollerStats> pollers;
}

enum StreamInitialSnapshotStatus {
  PENDING = 0,
  CAPTURED = 1,
  LIMIT_EXCEEDED = 2,
}

struct StreamInitialSnapshot {
  1: StreamInitialSnapshotStatus status = StreamInitialSnapshotStatus.PENDING;
  // Set only on success. Contains all areas and entries returned by the DUT.
  2: list<KvStore.Publication> publications;
  3: optional Types.RouteDatabase fib;
  4: optional OpenrCtrl.RouteDatabaseDetail fibDetail;
}

union FibStreamDelta {
  1: Types.RouteDatabaseDelta fib;
  2: OpenrCtrl.RouteDatabaseDeltaDetail fibDetail;
}

struct FibStreamSequenceExpectation {
  1: i32 subscriberId;
  // Exact consecutive deltas, limited to 128 and 1 MiB in Compact size.
  // Order is significant between deltas. Route lists are compared as bags.
  // Normal FIB performance annotations are ignored.
  2: list<FibStreamDelta> deltas;
  3: i32 timeoutMs;
}

enum StreamOverflowRecoveryStatus {
  READY = 1,
  PENDING = 2,
  SUCCEEDED = 3,
  FAILED = 4,
}

struct StreamOverflowRecovery {
  // Unset before the first overflow.
  1: optional StreamOverflowRecoveryStatus status;
  2: optional string nodeName;
  3: optional string error;
  // Available when captureInitialSnapshot is enabled. This is the replacement
  // subscription's snapshot, with the same limits as the first snapshot.
  4: optional StreamInitialSnapshot snapshot;
}

// An exact, future publication on one live KvStore subscription.
enum StreamEventKind {
  UNKNOWN = 0,
  UPDATE = 1,
  EXPIRY = 2,
}

struct StreamExpectation {
  1: i32 subscriberId;
  2: string area;
  3: string key;
  4: StreamEventKind kind;
  // Observation window from arm, in ms (1 through 300000).
  5: i32 timeoutMs;
  // Succeed if no matching publication is received during the window.
  6: bool absent = false;
  // Exact matches for UPDATE. An EXPIRY carries only the key.
  7: optional i64 version;
  8: optional string originatorId;
  9: optional binary value;
  // UPDATE defaults to a present value. Set false to match a TTL refresh or
  // metadata-only publication on the relevant subscriber.
  10: optional bool hasValue;
  11: optional i64 ttlVersion;
}

struct StreamValueExpectation {
  1: optional i64 version;
  2: optional string originatorId;
  3: optional binary value;
  // Defaults to true, as in StreamExpectation.
  4: optional bool hasValue;
  5: optional i64 ttlVersion;
}

struct StreamPublicationExpectation {
  1: string area;
  // Match these exact key and expiry sets in a single publication.
  2: map<string, StreamValueExpectation> keyVals;
  3: set<string> expiredKeys;
}

struct StreamSequenceExpectation {
  1: i32 subscriberId;
  // Check the next consecutive publications in this order.
  // Up to 128 publications and 1 MiB in Compact serialized size.
  // A case can arm this check while the subscriber is stalled, then resume it.
  2: list<StreamPublicationExpectation> publications;
  // Observation window from arm, in ms (1 through 300000).
  3: i32 timeoutMs;
}

enum StreamExpectationStatus {
  PENDING = 0,
  SATISFIED = 1,
  TIMED_OUT = 2,
  UNEXPECTED_EVENT = 3,
  INTERRUPTED = 4,
}

enum SetupErrorReason {
  TOPOLOGY_INVALID = 1,
  DUT_UNREACHABLE = 2,
  PORT_BIND_FAILED = 3,
  INJECTION_FAILED = 4,
  INTERNAL = 99,
}

exception AlreadyRunningError {
  @thrift.ExceptionMessage
  1: string message;
}
exception NotRunningError {
  @thrift.ExceptionMessage
  1: string message;
}
exception UnknownNodeError {
  @thrift.ExceptionMessage
  1: string message;
}
exception PrefixMutationError {
  @thrift.ExceptionMessage
  1: string message;
}

struct FakePeerKey {
  1: string peerName;
  2: string area;
  3: string key;
}

struct FakePeerTtlRefresh {
  1: i64 ttl;
  2: i64 ttlVersion;
}

enum FakePeerKvStoreOperation {
  UNKNOWN = 0,
  SYNC_DUMP = 1,
  FLOOD_WRITE = 2,
}

enum FakePeerKvStoreReply {
  UNKNOWN = 0,
  HOLD = 1,
  FAIL = 2,
}

struct FakePeerKvStoreAction {
  1: string peerName;
  2: string area;
  3: FakePeerKvStoreOperation operation;
  // If set, a request must contain this key in its hashes or write.
  4: optional string key;
}

struct FakePeerKvStoreRequest {
  1: FakePeerKvStoreOperation operation;
  2: list<string> keys;
  3: bool held = false;
  4: bool failed = false;
  5: KvStore.KeyVals values;
}

exception FakePeerKeyError {
  @thrift.ExceptionMessage
  1: string message;
}

exception UnknownAdjacencyError {
  @thrift.ExceptionMessage
  1: string message;
}
exception SparkPeerError {
  @thrift.ExceptionMessage
  1: string message;
}
exception StreamClientError {
  @thrift.ExceptionMessage
  1: string message;
}
exception SetupError {
  1: SetupErrorReason reason;
  @thrift.ExceptionMessage
  2: string message;
}

service ScaleTestServer {
  void startTest(1: ScaleTestConfig config) throws (
    1: AlreadyRunningError already,
    2: SetupError setup,
  );
  void stopTest() throws (1: NotRunningError notRunning);
  TestStatus getTestStatus();

  list<string> listNodes() throws (1: NotRunningError notRunning);

  // Advertise or replace the exact prefix from a synthetic node in its area.
  // The return value is the accepted KvStore version.
  i64 advertisePrefix(
    1: string nodeName,
    2: string area,
    3: Types.PrefixEntry prefix,
  ) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: PrefixMutationError failed,
  );

  // Publish a withdrawal for this synthetic node's exact prefix and area.
  i64 withdrawPrefix(
    1: string nodeName,
    2: string area,
    3: Network.IpPrefix prefix,
  ) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: PrefixMutationError failed,
  );

  // Seed a full value in exactly one simulated peer's store.
  void seedFakePeerKey(1: FakePeerKey key, 2: KvStore.Value value) throws (
    1: NotRunningError notRunning,
    2: FakePeerKeyError failed,
  );
  // Refresh the selected key's lifetime, preserving the current value.
  void refreshFakePeerKey(
    1: FakePeerKey key,
    2: FakePeerTtlRefresh refresh,
  ) throws (1: NotRunningError notRunning, 2: FakePeerKeyError failed);
  // Expire the key in the selected peer. Repeating expiry succeeds.
  void expireFakePeerKey(1: FakePeerKey key) throws (
    1: NotRunningError notRunning,
    2: FakePeerKeyError failed,
  );

  // Control the next matching request. Hold retains the normal reply until release.
  void armFakePeerReply(
    1: FakePeerKvStoreAction action,
    2: FakePeerKvStoreReply reply,
  ) throws (1: NotRunningError notRunning, 2: FakePeerKeyError failed);
  void releaseFakePeerReply(1: FakePeerKvStoreAction action) throws (
    1: NotRunningError notRunning,
    2: FakePeerKeyError failed,
  );
  list<FakePeerKvStoreRequest> getFakePeerRequests(
    1: string peerName,
    2: string area,
  ) throws (1: NotRunningError notRunning, 2: FakePeerKeyError failed);

  void downNode(1: string nodeName) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
  );
  void upNode(1: string nodeName) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
  );
  void downLink(1: string localNode, 2: string remoteNode) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );
  void upLink(1: string localNode, 2: string remoteNode) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );

  // Change one exact bidirectional link. A distinct RPC lets older testers
  // reject this operation without applying a node-pair change.
  void setLinkState(1: LinkRef link, 2: bool up) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );
  void flapLinkRef(1: LinkRef link, 2: i32 cycles, 3: i32 intervalMs) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );

  // Change the metric advertised by the selected link's local endpoint.
  // A node pair with parallel links requires an interface selector.
  void setLinkMetric(1: LinkRef link, 2: i32 metric) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );

  // Bulk variants: down/up a SET of nodes (or links) as ONE coherent KvStore
  // update wave so the DUT sees a single convergence event (e.g. "fail a pod"),
  // not N sequential ones. Validation is atomic — if ANY member is invalid the
  // whole batch is rejected and nothing is applied. Each affected neighbor's adj
  // DB is rebuilt exactly once against the final downed state.
  void downNodes(1: list<string> nodeNames) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
  );
  void upNodes(1: list<string> nodeNames) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
  );
  void downLinks(1: list<LinkRef> links) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );
  void upLinks(1: list<LinkRef> links) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );

  // Flap a single link: downLink -> wait intervalMs -> upLink, repeated `cycles`
  // times. A link flap is bidirectional, so each cycle withdraws/restores BOTH
  // endpoints' adjacencies (reuses the symmetric downLink/upLink path).
  //
  // FIRE-AND-FORGET: the call validates the link synchronously (so bad args /
  // not-running surface immediately) then runs the flap on a background worker
  // and returns right away — the operator can keep issuing commands and watch
  // getTestStatus(), whose downedLinks reflects the in-flight flap. cycles <= 0
  // is a no-op; a negative intervalMs is treated as 0. The link ends UP after a
  // clean flap; if the session is stopped mid-flap it may be left down.
  void flapLink(
    1: string localNode,
    2: string remoteNode,
    3: i32 cycles,
    4: i32 intervalMs,
  ) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );

  // Bulk fire-and-forget flap: flap a SET of links together — each cycle drives
  // the symmetric bulk downLinks/upLinks so all listed links go down (and back
  // up) as one coherent wave. Same fire-and-forget / validation semantics as
  // flapLink.
  void flapLinks(
    1: list<LinkRef> links,
    2: i32 cycles,
    3: i32 intervalMs,
  ) throws (
    1: NotRunningError notRunning,
    2: UnknownNodeError unknown,
    3: UnknownAdjacencyError unknownAdj,
  );

  // Empty regex = use the daemon's default counter set. Without a session,
  // reads the DUT of the stream clients. Empty when neither runs or the
  // read fails.
  map<string, i64> getDutCounters(1: string regexFilter);

  // Structured report of the simulated Spark neighbors: aggregate packet stats
  // plus the per-neighbor table. All-zero / empty when simulateNeighbors is
  // false for the active session.
  NeighborStats getNeighborStats() throws (1: NotRunningError notRunning);

  // Update the controls for an exact simulated peer. Previously delayed
  // packets for this peer are discarded when its controls change.
  void configureSparkPeer(
    1: string nodeName,
    2: SparkPeerControls controls,
  ) throws (1: NotRunningError notRunning, 2: SparkPeerError error);

  // Attempt a restarting Hello through the current packet controls, then wait
  // before restarting peer discovery.
  void restartSparkPeer(1: string nodeName, 2: i32 downtimeMs) throws (
    1: NotRunningError notRunning,
    2: SparkPeerError error,
  );

  // Query the DUT's currently computed route database and return route counts.
  // Pull-based equivalent of the legacy post-injection route verification; the
  // operator calls it once the DUT is expected to have converged. Returns zero
  // counts if the injector's channel to the DUT is not connected.
  RouteCounts verifyRoutes() throws (1: NotRunningError notRunning);

  /*
   * KvStore stream test clients (StreamClientsConfig). They run with or
   * without a session: startTest is optional, and stopTest leaves them
   * running. At most one set of clients runs at a time.
   */
  void startStreamClients(1: StreamClientsConfig config) throws (
    1: AlreadyRunningError already,
    2: StreamClientError invalid,
  );
  void changeStreamSubscribers(1: StreamSubscriberChange change) throws (
    1: StreamClientError invalid,
  );
  void stopStreamClients() throws (1: StreamClientError notStarted);
  // running is false when no stream clients run.
  StreamClientsStats getStreamClientsStats();
  // Read the saved snapshot for a subscriber with captureInitialSnapshot.
  StreamInitialSnapshot getInitialStreamSnapshot(1: i32 subscriberId) throws (
    1: StreamClientError invalid,
  );
  StreamOverflowRecovery getStreamOverflowRecovery(1: i32 subscriberId) throws (
    1: StreamClientError invalid,
  );

  // Arm before the lab trigger. Returns an id for this subscription slot.
  i64 armStreamExpectation(1: StreamExpectation spec) throws (
    1: StreamClientError invalid,
  );
  i64 armStreamSequenceExpectation(1: StreamSequenceExpectation spec) throws (
    1: StreamClientError invalid,
  );
  i64 armFibStreamSequenceExpectation(
    1: FibStreamSequenceExpectation spec,
  ) throws (1: StreamClientError invalid);
  StreamExpectationStatus getStreamExpectationStatus(
    1: i32 subscriberId,
    2: i64 id,
  ) throws (1: StreamClientError invalid);
}
