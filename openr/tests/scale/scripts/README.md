# OpenR Scale Test — Setup Scripts

Scripts for preparing a test server and an Arista EOS DUT to run the OpenR
scale test (`ScaleTestServer`). Both ends need matching VLAN sub-interfaces
and ip6tables rules that allow per-neighbor FakeKvStore Thrift traffic.

## Scripts

| Script              | Side        | Purpose                                                                |
| ------------------- | ----------- | ---------------------------------------------------------------------- |
| `setup_vlans.sh`     | Test server | Creates VLAN sub-interfaces, assigns IPs (`.1`), opens ip6tables.      |
| `setup_vlans_dut.sh` | EOS DUT     | Creates matching VLAN sub-interfaces, assigns IPs (`.2`), configures EOS via FastCli, opens ip6tables. |

Both must be run as root. Both are idempotent — re-running won't stack
duplicate ip6tables rules.

## Quick Start (4 VLANs)

On the test server:

```bash
sudo ./setup_vlans.sh eth0 4
# Creates eth0.1..eth0.4, IPv4 10.0.1.1/24..10.0.4.1/24, IPv6 fd00:0:0:1::1/64..
```

On the DUT (EOS — use the Linux interface name, e.g. `et4_15_1` for `Ethernet4/15/1`):

```bash
sudo ./setup_vlans_dut.sh et4_15_1 4
# Creates matching et4_15_1.1..et4_15_1.4, IPs end in .2
```

The setup_vlans.sh script prints an `--interfaces=` line you can paste into
`scale_test_server`:

```
Use with scale_test_server:
  --interfaces=eth0.1,eth0.2,eth0.3,eth0.4
```

## Larger Scale (e.g. 100 VLANs starting at ID 100)

```bash
sudo ./setup_vlans.sh     eth0 100 100   # server
sudo ./setup_vlans_dut.sh et4_15_1 100 100  # DUT
```

## Overriding ip6tables Port Ranges

Both scripts open ip6tables for the FakeKvStore Thrift servers spawned by
`ScaleTestServer` (one per simulated neighbor, starting at
`--fake_kvstore_base_port`, default `3000`).

Defaults:
- `INPUT_PORT_RANGE=3000:3500` (inbound to FakeKvStore servers)
- `OUTPUT_PORT_RANGE=3000:3100` (outbound replies)

Override when running with more neighbors or a different base port:

```bash
INPUT_PORT_RANGE=3000:3999 OUTPUT_PORT_RANGE=3000:3500 \
    sudo ./setup_vlans.sh eth0 800
```

## Cleanup

Each script prints a one-liner at the end to tear down the VLANs it created,
e.g.:

```bash
for i in $(seq 1 4); do sudo ip link delete eth0.$i; done
```

To remove the ip6tables rules:

```bash
sudo ip6tables -D INPUT  -p tcp --dport 3000:3500 -j ACCEPT
sudo ip6tables -D OUTPUT -p tcp --sport 3000:3100 -j ACCEPT
```

## KvStore Stream Clients

`scaletest stream-*` commands run KvStore stream test clients in
`scale_test_server_d`. Each subscriber calls `subscribeAndGetAreaKvStores` and
each poller calls `getKvStoreKeyValsFilteredArea`, on its own connection to the
DUT control port. The clients target the DUT in their config, or the DUT of the
active session when the config names none. They run with or without a session,
next to the session churn (node and link flaps) when one runs. They need no
running Open/R: a failed connection counts as a CONNECTION end, and the client
tries again after its reconnect delay.

```bash
scaletest stream-start --config stream.yaml
scaletest stream-change --ids 0 --stall
scaletest stream-stats
scaletest stream-stop
```

Example `stream.yaml`. Absent fields keep the defaults of
`if/ScaleTestServer.thrift`:

```yaml
dut:                         # optional; default: the session DUT
  host: "::1"
  port: 2018
subscribers:
  - count: 4
    keyPrefixes: ["adj:", "prefix:"]
    areas: ["0"]
    senderId: "scale-{id}"   # {id} becomes the subscriber id
    readDelayMs: 0           # delay per message
    bufferSize: 100          # credits per subscription; 0 = none until the first read
    reconnectDelayMs: 2000   # negative = wait for stream-change --reconnect
pollers:
  - count: 2
    keyPrefixes: ["adj:"]
    area: "0"
    intervalMs: 1000
    senderId: "poll-{id}"
```

`stream-stats` prints per subscriber the state, subscriptions, reconnects,
snapshot bytes, keys and latency, messages, bytes and keys received, and the
stream end reasons (LOADSHEDDING, OVERFLOW, BUDGET, CREDIT_TIMEOUT, SHUTDOWN,
CONNECTION, COMPLETED, CLIENT_CANCEL). It also prints the DUT counters that
match `--counters` (default `^subscribers\.kvstore`).

Set `connectionGroup: "holders"` on subscriber groups to share one connection.
Use `scaletest stream-change --ids 0 --cancel` to stop one subscriber. The
other subscribers on the connection continue reading.

Set `retainConnectionOnOverflow: true` to hold the affected connection after
overflow. After `stream-stats` shows `AWAITING_RECOVERY`, run
`scaletest stream-change --ids 0 --resume --recover-on-same-connection`.
Read the result with `scaletest stream-recovery --subscriber 0`.
The tester calls `getMyNodeName` and subscribes on the retained connection.
Set `captureInitialSnapshot: true` to include the replacement snapshot.

Set `kind: FIB` or `kind: FIB_DETAIL` to subscribe to the corresponding
Open/R FIB stream. Each subscriber has its own credit and cancellation.
FIB subscribers use the same overflow recovery controls. With snapshot
capture enabled, `stream-snapshot` returns the typed routes and next hops
in `fib` or `fibDetail`.

Arm an ordered FIB check with `stream-arm-expect --config <file>`. Use the
Thrift field names in the file and choose the union entry for the subscriber.
The tester compares the route contents and next hops in each delta. The order
of the deltas matters. Read the verdict with `stream-expect`.

```yaml
subscriberId: 0
timeoutMs: 5000
deltas:
  - fib:
      mplsRoutesToDelete: [101]
  - fib:
      mplsRoutesToDelete: [102]
```

`stream-scenario <name>` starts the clients, runs one test, prints the stats
and DUT counters after each phase, and stops the clients. `--dut-host` and
`--dut-port` name the DUT; without them, the scenario uses the session DUT:

| Scenario  | Test                                                                  |
| --------- | --------------------------------------------------------------------- |
| `steady`  | Subscribers and pollers for `--duration`.                             |
| `restart` | Subscribers across an Open/R restart (`--restart-cmd` or by hand).    |
| `cold-start` | Subscribers that start before Open/R (`--start-cmd` or by hand).   |
| `churn`   | Subscribers during flaps of `--links` (`--cycles`, `--interval`). Needs a session. |
| `stalled` | Subscriber 0 stalls for `--duration`, then resumes.                   |
| `cap`     | 20 subscribers against the subscriber cap of 16, with no retry.       |
| `gate`    | 8 stalled subscribers with no buffer hold their snapshot slots against the gate of 4, then resume. |

### Expect a KvStore stream publication

Start the stream clients and use `stream-stats` to confirm that the observer is `STREAMING`. Select the observer by its numeric subscriber ID.

Save `expected-update.yaml` with the exact area and key. Use `kind: update` for a publication with a value or `kind: expiry` for an entry in `expiredKeys`. An update can also match `version`, `originator_id`, and `value_hex` (the exact payload bytes in hexadecimal). An expiry carries only the key.

```yaml
subscriber: 0
area: "0"
key: "adj:lab-switch-1"
kind: update
version: 42
originator_id: "lab-switch-1"
timeout_ms: 30000
```

```sh
id=$(scaletest stream-arm-expect --config expected-update.yaml) || exit 1
# Run the lab trigger here. For example, change a lab link on the originator.
scaletest stream-expect --subscriber 0 --id "$id"
```

The arm command prints an ID after the tester installs the expectation. The window starts at arm time and can span 1 to 300000 milliseconds. Use a streaming subscriber with no read delay for a single event. The tester checks publications as it reads them from the stream. By default, an update expectation requires a value. Set `has_value: false` and `ttl_version` to check a TTL refresh on a subscriber with `ignoreTtl: false`. The same fields can check metadata-only updates on a subscriber with `doNotPublishValue: true`. An exact match can occur before `stream-expect` starts. `stream-expect` returns a nonzero status on timeout, mismatch, interrupted observation, or an invalid ID. A new arm replaces the previous result for that subscriber. A subscriber can have one pending expectation.

To check consecutive batches, use `publications` with a list of expected batches. Each batch gives the area, the exact set of `key_vals`, and any `expired_keys`. A case can arm a sequence while the subscriber is stalled, then resume it to check what was queued.

```yaml
subscriber: 0
timeout_ms: 1000
publications:
  - area: "0"
    key_vals:
      "test:key": {version: 3, has_value: false, ttl_version: 2}
  - area: "0"
    expired_keys: ["test:key"]
```

Set `absent: true` to fail on the matching event and pass after the full observation window. Use a subscriber with no key filter. List the area explicitly in the subscriber configuration and confirm that the DUT serves it. The tester checks the area against the initial snapshot. A stall, disconnect, or explicit reconnect before the verdict interrupts a pending observation. A negative result applies to the publications received on that subscriber.
