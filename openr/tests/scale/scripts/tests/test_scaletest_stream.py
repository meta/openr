# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is licensed under the MIT license found in the
# LICENSE file in the root directory of this source tree.


from __future__ import annotations

import io
import tempfile
import unittest
from contextlib import redirect_stdout
from typing import Any
from unittest.mock import AsyncMock

import later.unittest
from openr.tests.scale.ScaleTestServer.thrift_types import (
    DutConnection,
    FibStreamDelta,
    FibStreamSequenceExpectation,
    LinkRef,
    StreamClientsConfig,
    StreamClientsStats,
    StreamEndReason,
    StreamEventKind,
    StreamExpectation,
    StreamExpectationStatus,
    StreamInitialSnapshot,
    StreamInitialSnapshotStatus,
    StreamOverflowRecovery,
    StreamOverflowRecoveryStatus,
    StreamPollerGroup,
    StreamPollerStats,
    StreamPublicationExpectation,
    StreamSequenceExpectation,
    StreamSubscriberChange,
    StreamSubscriberGroup,
    StreamSubscriberKind,
    StreamSubscriberState,
    StreamSubscriberStats,
    StreamValueExpectation,
)
from openr.tests.scale.scripts.scaletest import _parse_args
from openr.tests.scale.scripts.scaletest_stream import (
    _parse_expectation,
    build_change,
    build_stream_config,
    cmd_stream_arm_expect,
    cmd_stream_change,
    cmd_stream_expect,
    cmd_stream_recovery,
    cmd_stream_snapshot,
    format_stream_stats,
    run_scenario,
)
from openr.thrift.KvStore.thrift_types import FilterOperator, Publication, Value
from openr.thrift.Types.thrift_types import RouteDatabaseDelta
from thrift.python.serializer import deserialize, Protocol, serialize


class BuildStreamConfigTest(unittest.TestCase):
    def test_maps_subscriber_and_poller_fields(self) -> None:
        doc = {
            "subscribers": [
                {
                    "count": 3,
                    "keyPrefixes": ["adj:"],
                    "areas": ["0"],
                    "senderId": "scale-{id}",
                    "ignoreTtl": False,
                    "readDelayMs": 5,
                    "bufferSize": 0,
                    "reconnectDelayMs": -1,
                    "stalled": True,
                    "originatorIds": ["node1", "node2"],
                    "filterOperator": "AND",
                    "doNotPublishValue": True,
                    "captureInitialSnapshot": True,
                }
            ],
            "pollers": [
                {"count": 2, "keyPrefixes": ["prefix:"], "area": "1", "intervalMs": 500}
            ],
        }
        expected = StreamClientsConfig(
            subscribers=[
                StreamSubscriberGroup(
                    count=3,
                    keyPrefixes=["adj:"],
                    areas={"0"},
                    senderId="scale-{id}",
                    ignoreTtl=False,
                    readDelayMs=5,
                    bufferSize=0,
                    reconnectDelayMs=-1,
                    stalled=True,
                    originatorIds={"node1", "node2"},
                    filterOperator=FilterOperator.AND,
                    doNotPublishValue=True,
                    captureInitialSnapshot=True,
                )
            ],
            pollers=[
                StreamPollerGroup(
                    count=2, keyPrefixes=["prefix:"], area="1", intervalMs=500
                )
            ],
        )
        self.assertEqual(build_stream_config(doc), expected)

    def test_maps_dut(self) -> None:
        config = build_stream_config({"dut": {"host": "dut.example", "port": 2018}})
        self.assertEqual(config.dut, DutConnection(host="dut.example", port=2018))

    def test_absent_fields_keep_idl_defaults(self) -> None:
        config = build_stream_config({"subscribers": [{"count": 1}]})
        self.assertEqual(
            config, StreamClientsConfig(subscribers=[StreamSubscriberGroup(count=1)])
        )

    def test_unknown_field_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, "unknown fields: readDelay"):
            build_stream_config({"subscribers": [{"readDelay": 5}]})

    def test_scalar_key_prefixes_raises(self) -> None:
        # A bare scalar would become one key prefix per character.
        with self.assertRaisesRegex(ValueError, r"subscribers\[0\]\.keyPrefixes"):
            build_stream_config({"subscribers": [{"keyPrefixes": "adj:"}]})

    def test_unknown_filter_operator_raises(self) -> None:
        with self.assertRaisesRegex(ValueError, "expected AND or OR"):
            build_stream_config({"subscribers": [{"filterOperator": "XOR"}]})

    def test_maps_fib_modes(self) -> None:
        config = build_stream_config(
            {"subscribers": [{"kind": "FIB"}, {"kind": "fib_detail"}]}
        )
        self.assertEqual(
            [StreamSubscriberKind.FIB, StreamSubscriberKind.FIB_DETAIL],
            [group.kind for group in config.subscribers],
        )


class StreamInitialSnapshotTest(later.unittest.TestCase):
    async def test_prints_exact_snapshot(self) -> None:
        client = AsyncMock()
        snapshot = StreamInitialSnapshot(
            status=StreamInitialSnapshotStatus.CAPTURED,
            publications=[
                Publication(
                    area="0",
                    keyVals={
                        "test:key": Value(
                            version=3, originatorId="node1", value=b"\x00\xff"
                        )
                    },
                )
            ],
        )
        client.getInitialStreamSnapshot.return_value = snapshot
        args = _parse_args(["stream-snapshot", "--subscriber", "2"])
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, await cmd_stream_snapshot(client, args))
        client.getInitialStreamSnapshot.assert_awaited_once_with(2)
        self.assertEqual(
            snapshot,
            deserialize(StreamInitialSnapshot, out.getvalue().encode(), Protocol.JSON),
        )


class StreamExpectationTest(later.unittest.TestCase):
    async def test_arm_loads_yaml_and_prints_id(self) -> None:
        client = AsyncMock()
        client.armStreamExpectation.return_value = 57
        out = io.StringIO()
        with tempfile.NamedTemporaryFile(mode="w") as f:
            f.write(
                'subscriber: 2\narea: "0"\nkey: "test:key"\nkind: update\n'
                'timeout_ms: 1000\nversion: 42\noriginator_id: n1\nvalue_hex: "00ff"\n'
            )
            f.flush()
            args = _parse_args(["stream-arm-expect", "--config", f.name])
            with redirect_stdout(out):
                self.assertEqual(await cmd_stream_arm_expect(client, args), 0)
        client.armStreamExpectation.assert_awaited_once_with(
            StreamExpectation(
                subscriberId=2,
                area="0",
                key="test:key",
                kind=StreamEventKind.UPDATE,
                timeoutMs=1000,
                version=42,
                originatorId="n1",
                value=b"\x00\xff",
            )
        )
        self.assertEqual(out.getvalue(), "57\n")

    async def test_arm_loads_ordered_batches(self) -> None:
        client = AsyncMock()
        client.armStreamSequenceExpectation.return_value = 58
        out = io.StringIO()
        with tempfile.NamedTemporaryFile(mode="w") as f:
            f.write(
                "subscriber: 1\ntimeout_ms: 1000\npublications:\n"
                '  - area: "0"\n    key_vals:\n'
                '      "test:key": {version: 3, has_value: false, ttl_version: 2}\n'
                '  - area: "0"\n    expired_keys: ["test:key"]\n'
            )
            f.flush()
            args = _parse_args(["stream-arm-expect", "--config", f.name])
            with redirect_stdout(out):
                self.assertEqual(0, await cmd_stream_arm_expect(client, args))
        client.armStreamSequenceExpectation.assert_awaited_once_with(
            StreamSequenceExpectation(
                subscriberId=1,
                timeoutMs=1000,
                publications=[
                    StreamPublicationExpectation(
                        area="0",
                        keyVals={
                            "test:key": StreamValueExpectation(
                                version=3, hasValue=False, ttlVersion=2
                            )
                        },
                    ),
                    StreamPublicationExpectation(area="0", expiredKeys={"test:key"}),
                ],
            )
        )
        self.assertEqual("58\n", out.getvalue())

    async def test_arm_loads_typed_fib_deltas(self) -> None:
        client = AsyncMock()
        client.armFibStreamSequenceExpectation.return_value = 59
        expected = FibStreamSequenceExpectation(
            subscriberId=1,
            timeoutMs=1000,
            deltas=[FibStreamDelta(fib=RouteDatabaseDelta(mplsRoutesToDelete=[101]))],
        )
        with tempfile.NamedTemporaryFile(mode="wb") as f:
            f.write(serialize(expected, Protocol.JSON))
            f.flush()
            args = _parse_args(["stream-arm-expect", "--config", f.name])
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(0, await cmd_stream_arm_expect(client, args))
        client.armFibStreamSequenceExpectation.assert_awaited_once_with(expected)
        self.assertEqual("59\n", out.getvalue())

    async def test_changes_one_subscriber_and_reads_recovery(self) -> None:
        client = AsyncMock()
        for option, change in (
            ("--cancel", StreamSubscriberChange(ids=[2], cancel=True)),
            (
                "--recover-on-same-connection",
                StreamSubscriberChange(ids=[2], recoverOnSameConnection=True),
            ),
        ):
            args = _parse_args(["stream-change", "--ids", "2", option])
            self.assertEqual(0, await cmd_stream_change(client, args))
            client.changeStreamSubscribers.assert_awaited_with(change)

        expected = StreamOverflowRecovery(
            status=StreamOverflowRecoveryStatus.SUCCEEDED, nodeName="dut"
        )
        client.getStreamOverflowRecovery.return_value = expected
        args = _parse_args(["stream-recovery", "--subscriber", "2"])
        out = io.StringIO()
        with redirect_stdout(out):
            self.assertEqual(0, await cmd_stream_recovery(client, args))
        client.getStreamOverflowRecovery.assert_awaited_once_with(2)
        self.assertEqual(
            expected,
            deserialize(StreamOverflowRecovery, out.getvalue().encode(), Protocol.JSON),
        )

    async def test_expect_waits_and_returns_terminal_verdict(self) -> None:
        client = AsyncMock()
        client.getStreamExpectationStatus.side_effect = [
            StreamExpectationStatus.PENDING,
            StreamExpectationStatus.SATISFIED,
        ]
        args = _parse_args(["stream-expect", "--subscriber", "2", "--id", "57"])
        self.assertEqual(await cmd_stream_expect(client, args), 0)
        self.assertEqual(client.getStreamExpectationStatus.await_count, 2)
        client.getStreamExpectationStatus.assert_awaited_with(2, 57)

    async def test_expect_raises_on_unsatisfied_verdict(self) -> None:
        client = AsyncMock()
        args = _parse_args(["stream-expect", "--subscriber", "2", "--id", "57"])
        for status in (
            StreamExpectationStatus.TIMED_OUT,
            StreamExpectationStatus.UNEXPECTED_EVENT,
            StreamExpectationStatus.INTERRUPTED,
        ):
            with self.subTest(status=status):
                client.getStreamExpectationStatus.return_value = status
                with self.assertRaisesRegex(ValueError, status.name):
                    await cmd_stream_expect(client, args)

    def test_rejects_invalid_expectation_fields(self) -> None:
        spec = {
            "subscriber": 2,
            "area": "0",
            "key": "test:key",
            "kind": "expiry",
            "timeout_ms": 1000,
        }
        for fields, error in (
            ({"version": 1}, "expiry carries only the key"),
            ({"subscriber": True}, "subscriber"),
            ({"timeout_ms": 0}, "timeout_ms"),
            ({"absent": "true"}, "absent must be"),
            ({"key_prefix": "test:"}, "unknown expectation fields"),
        ):
            with self.subTest(fields=fields):
                with self.assertRaisesRegex(ValueError, error):
                    _parse_expectation(spec | fields)


class BuildChangeTest(unittest.TestCase):
    def test_unset_options_stay_unset(self) -> None:
        self.assertEqual(
            build_change([1, 2], stalled=True),
            StreamSubscriberChange(ids=[1, 2], stalled=True),
        )


class FormatStreamStatsTest(unittest.TestCase):
    def test_lists_end_reasons_errors_and_counters(self) -> None:
        stats = StreamClientsStats(
            running=True,
            subscribers=[
                StreamSubscriberStats(
                    id=0,
                    state=StreamSubscriberState.STOPPED,
                    lastEndReason=StreamEndReason.LOADSHEDDING,
                    endReasons={StreamEndReason.LOADSHEDDING: 1},
                    lastError="too many subscribers",
                )
            ],
            pollers=[StreamPollerStats(id=0, polls=7)],
        )
        text = format_stream_stats(
            stats, {"subscribers.kvstore.subscribe_rejects.count": 1}
        )
        self.assertIn("LOADSHEDDING=1", text)
        self.assertIn("subscriber 0 last error: too many subscribers", text)
        self.assertIn("subscribers.kvstore.subscribe_rejects.count\t1", text)


class FakeScaleTestClient:
    """Records the ScaleTestServer calls of a scenario."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, Any]] = []
        self.stats = StreamClientsStats(running=False)

    async def startStreamClients(self, config: StreamClientsConfig) -> None:
        self.calls.append(("start", config))
        count = sum(group.count for group in config.subscribers)
        self.stats = StreamClientsStats(
            running=True,
            subscribers=[
                StreamSubscriberStats(id=i, subscriptions=1) for i in range(count)
            ],
        )

    async def changeStreamSubscribers(self, change: StreamSubscriberChange) -> None:
        self.calls.append(("change", change))

    async def stopStreamClients(self) -> None:
        self.calls.append(("stop", None))
        self.stats = StreamClientsStats(running=False)

    async def getStreamClientsStats(self) -> StreamClientsStats:
        return self.stats

    async def getDutCounters(self, regex: str) -> dict[str, int]:
        return {}

    async def flapLinks(self, links: list[LinkRef], cycles: int, interval: int) -> None:
        self.calls.append(("flap", (list(links), cycles, interval)))


class RunScenarioTest(later.unittest.TestCase):
    async def test_gate_holds_snapshots_then_resumes(self) -> None:
        client = FakeScaleTestClient()
        await run_scenario(
            client, _parse_args(["stream-scenario", "gate", "--settle", "0"])
        )
        self.assertEqual(
            client.calls,
            [
                (
                    "start",
                    StreamClientsConfig(
                        subscribers=[
                            StreamSubscriberGroup(
                                count=8,
                                areas={"0"},
                                senderId="scale-{id}",
                                stalled=True,
                                bufferSize=0,
                                reconnectDelayMs=-1,
                            )
                        ]
                    ),
                ),
                ("change", StreamSubscriberChange(ids=[], stalled=False)),
                ("stop", None),
            ],
        )

    async def test_stalled_stalls_then_resumes_subscriber_zero(self) -> None:
        client = FakeScaleTestClient()
        await run_scenario(
            client,
            _parse_args(
                ["stream-scenario", "stalled", "--duration", "0", "--settle", "0"]
            ),
        )
        changes = [arg for name, arg in client.calls if name == "change"]
        self.assertEqual(
            changes,
            [
                StreamSubscriberChange(ids=[0], stalled=True),
                StreamSubscriberChange(ids=[0], stalled=False),
            ],
        )

    async def test_churn_flaps_links(self) -> None:
        client = FakeScaleTestClient()
        args = _parse_args(
            ["stream-scenario", "churn", "--links", "a:b", "--duration", "0"]
            + ["--cycles", "2", "--interval", "100", "--settle", "0"]
        )
        await run_scenario(client, args)
        flaps = [arg for name, arg in client.calls if name == "flap"]
        self.assertEqual(flaps, [([LinkRef(localNode="a", remoteNode="b")], 2, 100)])

    async def test_churn_without_links_starts_nothing(self) -> None:
        client = FakeScaleTestClient()
        with self.assertRaisesRegex(ValueError, "--links"):
            await run_scenario(client, _parse_args(["stream-scenario", "churn"]))
        self.assertEqual(client.calls, [])

    async def test_dut_host_names_the_dut(self) -> None:
        client = FakeScaleTestClient()
        args = _parse_args(
            ["stream-scenario", "steady", "--duration", "0", "--settle", "0"]
            + ["--dut-host", "dut.example", "--dut-port", "2018"]
        )
        await run_scenario(client, args)
        config = client.calls[0][1]
        self.assertEqual(config.dut, DutConnection(host="dut.example", port=2018))

    async def test_cold_start_starts_clients_before_open_r(self) -> None:
        client = FakeScaleTestClient()
        args = _parse_args(
            ["stream-scenario", "cold-start", "--duration", "0", "--settle", "0"]
            + ["--pollers", "1"]
        )
        await run_scenario(client, args)
        self.assertEqual([name for name, _ in client.calls], ["start", "stop"])
        config = client.calls[0][1]
        self.assertEqual(
            [group.senderId for group in config.pollers], ["scale-poll-{id}"]
        )

    async def test_keep_leaves_clients_running(self) -> None:
        client = FakeScaleTestClient()
        await run_scenario(
            client, _parse_args(["stream-scenario", "cap", "--settle", "0", "--keep"])
        )
        self.assertEqual([name for name, _ in client.calls], ["start"])
