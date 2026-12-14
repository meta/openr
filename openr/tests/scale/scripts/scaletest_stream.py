# Copyright (c) Meta Platforms, Inc. and affiliates.
#
# This source code is licensed under the MIT license found in the
# LICENSE file in the root directory of this source tree.


"""KvStore stream test client commands for the scale-test CLI.

The stream clients run in `scale_test_server_d`: subscribers on
subscribeAndGetAreaKvStores and pollers on getKvStoreKeyValsFilteredArea, each
on its own connection to the DUT control port. They target the DUT in their
config, or the DUT of the active session when the config names none. They run
with or without a session and need no running Open/R: a failed connection
counts as a CONNECTION end, and the client retries.

Subcommands:
  stream-start --config <yaml>  Start stream subscribers and pollers.
  stream-snapshot --subscriber  Print a saved initial KvStore snapshot.
  stream-recovery --subscriber  Print a same-connection recovery result.
  stream-arm-expect --config    Arm a publication or ordered sequence from YAML.
  stream-expect                 Report the verdict for an armed expectation.
  stream-change [options]       Change the read delay, stall, buffer size, or
                                reconnect subscribers.
  stream-stop                   Stop the stream clients.
  stream-stats [--counters RE]  Print the client stats and the DUT counters.
  stream-scenario <name>        Run a scenario and print the stats and the DUT
                                counters after each phase.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import shlex
import subprocess
from collections.abc import Awaitable, Callable, Iterable, Mapping
from typing import Any

import yaml
from openr.tests.scale.ScaleTestServer.thrift_types import (
    DutConnection,
    FibStreamSequenceExpectation,
    LinkRef,
    StreamClientsConfig,
    StreamClientsStats,
    StreamEventKind,
    StreamExpectation,
    StreamExpectationStatus,
    StreamInitialSnapshotStatus,
    StreamOverflowRecoveryStatus,
    StreamPollerGroup,
    StreamPublicationExpectation,
    StreamSequenceExpectation,
    StreamSubscriberChange,
    StreamSubscriberGroup,
    StreamSubscriberKind,
    StreamValueExpectation,
)
from openr.thrift.KvStore.thrift_types import FilterOperator
from thrift.python.serializer import deserialize, Protocol, serialize

# DUT counters of the Open/R KvStore stream protections.
DEFAULT_COUNTER_REGEX = r"^subscribers\.kvstore"
# Open/R admission limits: kvstore_stream_max_subscribers and
# kvstore_stream_max_snapshots_in_flight.
DUT_MAX_SUBSCRIBERS = 16
DUT_MAX_SNAPSHOTS_IN_FLIGHT = 4

Handler = Callable[[Any, argparse.Namespace], Awaitable[int]]


def _str_list(value: Any) -> list[str]:
    # A bare scalar would become a list of characters; require a YAML list.
    if not isinstance(value, list):
        raise ValueError(f"expected a list (got {type(value).__name__})")
    return [str(v) for v in value]


def _filter_operator(value: Any) -> FilterOperator:
    try:
        return FilterOperator[str(value).upper()]
    except KeyError as ex:
        raise ValueError("expected AND or OR") from ex


def _subscriber_kind(value: Any) -> StreamSubscriberKind:
    try:
        return StreamSubscriberKind[str(value).upper()]
    except KeyError as ex:
        raise ValueError("expected KVSTORE, FIB, or FIB_DETAIL") from ex


_SUBSCRIBER_FIELDS: dict[str, Callable[[Any], Any]] = {
    "count": int,
    "keyPrefixes": _str_list,
    "areas": lambda v: set(_str_list(v)),
    "senderId": str,
    "ignoreTtl": bool,
    "readDelayMs": int,
    "bufferSize": int,
    "reconnectDelayMs": int,
    "stalled": bool,
    "originatorIds": lambda v: set(_str_list(v)),
    "filterOperator": _filter_operator,
    "doNotPublishValue": bool,
    "captureInitialSnapshot": bool,
    "connectionGroup": str,
    "retainConnectionOnOverflow": bool,
    "kind": _subscriber_kind,
}

_POLLER_FIELDS: dict[str, Callable[[Any], Any]] = {
    "count": int,
    "keyPrefixes": _str_list,
    "area": str,
    "intervalMs": int,
    "senderId": str,
}

_DUT_FIELDS: dict[str, Callable[[Any], Any]] = {
    "host": str,
    "port": int,
}


def _build_fields(
    doc: Any, fields: Mapping[str, Callable[[Any], Any]], section: str
) -> dict[str, Any]:
    if not isinstance(doc, Mapping):
        raise ValueError(f"{section} must be a mapping")
    unknown = sorted(set(doc) - set(fields))
    if unknown:
        raise ValueError(f"{section} has unknown fields: {', '.join(unknown)}")
    out = {}
    for key, convert in fields.items():
        if key not in doc:
            continue
        try:
            out[key] = convert(doc[key])
        except ValueError as ex:
            raise ValueError(f"{section}.{key}: {ex}") from ex
    return out


def _groups(doc: Mapping[str, Any], name: str) -> list[Any]:
    groups = doc.get(name) or []
    if not isinstance(groups, list):
        raise ValueError(f"{name} must be a list of groups")
    return groups


def build_stream_config(doc: Mapping[str, Any]) -> StreamClientsConfig:
    """Converts a parsed YAML mapping into a StreamClientsConfig.

    Fields absent from the YAML keep their Thrift IDL defaults.
    """
    unknown = sorted(set(doc) - {"dut", "subscribers", "pollers"})
    if unknown:
        raise ValueError(f"unknown sections: {', '.join(unknown)}")
    dut = DutConnection(**_build_fields(doc.get("dut") or {}, _DUT_FIELDS, "dut"))
    subscribers = [
        StreamSubscriberGroup(
            **_build_fields(group, _SUBSCRIBER_FIELDS, f"subscribers[{i}]")
        )
        for i, group in enumerate(_groups(doc, "subscribers"))
    ]
    pollers = [
        StreamPollerGroup(**_build_fields(group, _POLLER_FIELDS, f"pollers[{i}]"))
        for i, group in enumerate(_groups(doc, "pollers"))
    ]
    return StreamClientsConfig(subscribers=subscribers, pollers=pollers, dut=dut)


def build_change(
    ids: Iterable[int],
    read_delay_ms: int | None = None,
    stalled: bool | None = None,
    buffer_size: int | None = None,
    reconnect: bool = False,
    cancel: bool = False,
    recover_on_same_connection: bool = False,
) -> StreamSubscriberChange:
    return StreamSubscriberChange(
        ids=list(ids),
        readDelayMs=read_delay_ms,
        stalled=stalled,
        bufferSize=buffer_size,
        reconnect=reconnect,
        cancel=cancel,
        recoverOnSameConnection=recover_on_same_connection,
    )


def _format_end_reasons(end_reasons: Mapping[Any, int]) -> str:
    if not end_reasons:
        return "-"
    return ",".join(
        f"{reason.name}={count}"
        for reason, count in sorted(end_reasons.items(), key=lambda kv: kv[0].value)
    )


def format_stream_stats(stats: StreamClientsStats, counters: Mapping[str, int]) -> str:
    lines = [f"running: {stats.running}"]
    if stats.subscribers:
        lines.append(
            f"{'SUB':>4} {'STATE':<10} {'STALL':<5} {'DELAY':>5} {'BUF':>4} "
            f"{'SUBS':>4} {'RECON':>5} {'SNAP_BYTES':>11} {'SNAP_KEYS':>9} "
            f"{'SNAP_MS':>7} {'MSGS':>7} {'BYTES':>11} {'KEYS':>8} "
            f"{'LAST_END':<14} END_REASONS"
        )
        for s in stats.subscribers:
            lines.append(
                f"{s.id:>4} {s.state.name:<10} {'yes' if s.stalled else 'no':<5} "
                f"{s.readDelayMs:>5} {s.bufferSize:>4} {s.subscriptions:>4} "
                f"{s.reconnects:>5} {s.snapshotBytes:>11} {s.snapshotKeys:>9} "
                f"{s.snapshotLatencyMs:>7} {s.messagesReceived:>7} "
                f"{s.bytesReceived:>11} {s.keysReceived:>8} "
                f"{s.lastEndReason.name:<14} {_format_end_reasons(s.endReasons)}"
            )
        errors = [s for s in stats.subscribers if s.lastError]
        for s in errors:
            lines.append(f"subscriber {s.id} last error: {s.lastError}")
    if stats.pollers:
        lines.append(
            f"{'POLL':>4} {'POLLS':>6} {'ERRORS':>6} {'LAST_BYTES':>11} "
            f"{'LAST_KEYS':>9} {'LAST_MS':>7} {'MAX_MS':>7}"
        )
        for p in stats.pollers:
            lines.append(
                f"{p.id:>4} {p.polls:>6} {p.errors:>6} {p.lastBytes:>11} "
                f"{p.lastKeys:>9} {p.lastLatencyMs:>7} {p.maxLatencyMs:>7}"
            )
            if p.lastError:
                lines.append(f"poller {p.id} last error: {p.lastError}")
    lines.append("DUT counters:")
    if not counters:
        lines.append("  (none)")
    for key in sorted(counters):
        lines.append(f"  {key}\t{counters[key]}")
    return "\n".join(lines)


async def _print_report(client: Any, regex: str, title: str | None = None) -> None:
    stats = await client.getStreamClientsStats()
    counters = await client.getDutCounters(regex)
    if title:
        print(f"== {title} ==")
    print(format_stream_stats(stats, counters))


async def cmd_stream_start(client: Any, args: argparse.Namespace) -> int:
    with open(args.config) as f:
        doc = yaml.safe_load(f) or {}
    config = build_stream_config(doc)
    await client.startStreamClients(config)
    print(
        f"stream clients started: "
        f"{sum(g.count for g in config.subscribers)} subscribers, "
        f"{sum(g.count for g in config.pollers)} pollers"
    )
    return 0


async def cmd_stream_snapshot(client: Any, args: argparse.Namespace) -> int:
    snapshot = await client.getInitialStreamSnapshot(args.subscriber)
    print(serialize(snapshot, Protocol.JSON).decode())
    return 0 if snapshot.status == StreamInitialSnapshotStatus.CAPTURED else 1


async def cmd_stream_recovery(client: Any, args: argparse.Namespace) -> int:
    recovery = await client.getStreamOverflowRecovery(args.subscriber)
    print(serialize(recovery, Protocol.JSON).decode())
    return 0 if recovery.status == StreamOverflowRecoveryStatus.SUCCEEDED else 1


_VALUE_MATCH_FIELDS = {
    "version",
    "originator_id",
    "value_hex",
    "has_value",
    "ttl_version",
}


def _parse_update_match(doc: Mapping[str, Any], kind: str) -> dict[str, Any]:
    fields = _VALUE_MATCH_FIELDS & doc.keys()
    if kind == "expiry" and fields:
        raise ValueError("expiry carries only the key")
    version = doc.get("version")
    if "version" in fields and (type(version) is not int or not 0 < version < 2**63):
        raise ValueError("version must be a positive i64")
    originator_id = doc.get("originator_id")
    if "originator_id" in fields and not isinstance(originator_id, str):
        raise ValueError("originator_id must be a string")
    has_value = doc.get("has_value")
    if "has_value" in fields and type(has_value) is not bool:
        raise ValueError("has_value must be a boolean")
    ttl_version = doc.get("ttl_version")
    if "ttl_version" in fields and (
        type(ttl_version) is not int or not 0 <= ttl_version < 2**63
    ):
        raise ValueError("ttl_version must be a non-negative i64")
    value = None
    if "value_hex" in fields:
        value_hex = doc["value_hex"]
        if not isinstance(value_hex, str):
            raise ValueError("value_hex must be a string of hexadecimal bytes")
        try:
            value = bytes.fromhex(value_hex)
        except ValueError as ex:
            raise ValueError("value_hex must be a string of hexadecimal bytes") from ex
        if has_value is False:
            raise ValueError("value_hex requires a present value")
    return {
        "version": version,
        "originatorId": originator_id,
        "value": value,
        "hasValue": has_value,
        "ttlVersion": ttl_version,
    }


def _expectation_window(doc: Mapping[str, Any]) -> tuple[int, int]:
    subscriber = doc.get("subscriber")
    if type(subscriber) is not int or not 0 <= subscriber < 2**31:
        raise ValueError("subscriber must be a non-negative i32")
    timeout_ms = doc.get("timeout_ms")
    if type(timeout_ms) is not int or not 1 <= timeout_ms <= 300_000:
        raise ValueError("timeout_ms must be an integer in 1..300000")
    return subscriber, timeout_ms


def _parse_expectation(doc: Any) -> StreamExpectation:
    required = {"subscriber", "area", "key", "kind", "timeout_ms"}
    allowed = required | {"absent"} | _VALUE_MATCH_FIELDS
    if not isinstance(doc, Mapping):
        raise ValueError("stream expectation must be a mapping")
    unknown = doc.keys() - allowed
    if unknown:
        raise ValueError(f"unknown expectation fields: {sorted(map(str, unknown))}")
    if missing := required - doc.keys():
        raise ValueError(f"missing expectation fields: {sorted(missing)}")
    subscriber, timeout_ms = _expectation_window(doc)
    for name in ("area", "key"):
        if not isinstance(doc[name], str) or not doc[name]:
            raise ValueError(f"{name} must be a nonempty string")
    kind = doc["kind"]
    if kind not in ("update", "expiry"):
        raise ValueError("kind must be update or expiry")
    absent = doc.get("absent", False)
    if type(absent) is not bool:
        raise ValueError("absent must be a boolean")
    return StreamExpectation(
        subscriberId=subscriber,
        area=doc["area"],
        key=doc["key"],
        kind=StreamEventKind.UPDATE if kind == "update" else StreamEventKind.EXPIRY,
        timeoutMs=timeout_ms,
        absent=absent,
        **_parse_update_match(doc, kind),
    )


def _parse_publication_expectation(doc: Any) -> StreamPublicationExpectation:
    if not isinstance(doc, Mapping):
        raise ValueError("each expected publication must be a mapping")
    if unknown := doc.keys() - {"area", "key_vals", "expired_keys"}:
        raise ValueError(f"unknown publication fields: {sorted(map(str, unknown))}")
    area = doc.get("area")
    if not isinstance(area, str) or not area:
        raise ValueError("expected publication requires a nonempty area")
    key_vals = doc.get("key_vals", {})
    if not isinstance(key_vals, Mapping):
        raise ValueError("key_vals must map keys to value expectations")
    values = {}
    for key, match in key_vals.items():
        if not isinstance(key, str) or not key or not isinstance(match, Mapping):
            raise ValueError("key_vals must map nonempty string keys to mappings")
        if unknown := match.keys() - _VALUE_MATCH_FIELDS:
            raise ValueError(f"unknown value fields: {sorted(map(str, unknown))}")
        values[key] = StreamValueExpectation(**_parse_update_match(match, "update"))
    expired = doc.get("expired_keys", [])
    if not isinstance(expired, list) or any(
        not isinstance(key, str) or not key for key in expired
    ):
        raise ValueError("expired_keys must be a list of nonempty strings")
    return StreamPublicationExpectation(
        area=area, keyVals=values, expiredKeys=set(expired)
    )


def _parse_sequence_expectation(doc: Mapping[str, Any]) -> StreamSequenceExpectation:
    if unknown := doc.keys() - {"subscriber", "timeout_ms", "publications"}:
        raise ValueError(f"unknown sequence fields: {sorted(map(str, unknown))}")
    subscriber, timeout_ms = _expectation_window(doc)
    publications = doc.get("publications")
    if not isinstance(publications, list) or not 1 <= len(publications) <= 128:
        raise ValueError("expected 1..128 publications")
    return StreamSequenceExpectation(
        subscriberId=subscriber,
        timeoutMs=timeout_ms,
        publications=[_parse_publication_expectation(pub) for pub in publications],
    )


async def cmd_stream_arm_expect(client: Any, args: argparse.Namespace) -> int:
    with open(args.config) as f:
        doc = yaml.safe_load(f)
    if isinstance(doc, Mapping) and "deltas" in doc:
        spec = deserialize(
            FibStreamSequenceExpectation, json.dumps(doc).encode(), Protocol.JSON
        )
        observation_id = await client.armFibStreamSequenceExpectation(spec)
    elif isinstance(doc, Mapping) and "publications" in doc:
        observation_id = await client.armStreamSequenceExpectation(
            _parse_sequence_expectation(doc)
        )
    else:
        observation_id = await client.armStreamExpectation(_parse_expectation(doc))
    print(observation_id, flush=True)
    return 0


async def cmd_stream_expect(client: Any, args: argparse.Namespace) -> int:
    async with asyncio.timeout(305):
        while True:
            status = await client.getStreamExpectationStatus(args.subscriber, args.id)
            if status != StreamExpectationStatus.PENDING:
                break
            await asyncio.sleep(0.05)
    if status != StreamExpectationStatus.SATISFIED:
        raise ValueError(
            f"subscriber {args.subscriber}, expectation {args.id}: {status.name}"
        )
    print(f"subscriber {args.subscriber}, expectation {args.id}: SATISFIED")
    return 0


async def cmd_stream_change(client: Any, args: argparse.Namespace) -> int:
    change = build_change(
        args.ids,
        read_delay_ms=args.read_delay,
        stalled=args.stalled,
        buffer_size=args.buffer,
        reconnect=args.reconnect,
        cancel=args.cancel,
        recover_on_same_connection=args.recover_on_same_connection,
    )
    await client.changeStreamSubscribers(change)
    print(f"changed subscribers: {', '.join(map(str, args.ids)) or 'all'}")
    return 0


async def cmd_stream_stop(client: Any, args: argparse.Namespace) -> int:
    await client.stopStreamClients()
    print("stream clients stopped")
    return 0


async def cmd_stream_stats(client: Any, args: argparse.Namespace) -> int:
    await _print_report(client, args.counters)
    return 0


async def _wait_subscribed(client: Any, timeout_s: float) -> bool:
    """Waits until every subscriber holds a subscription or stopped."""
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout_s
    while True:
        stats = await client.getStreamClientsStats()
        if all(
            s.subscriptions > 0 or s.lastEndReason.value != 0 for s in stats.subscribers
        ):
            return True
        if loop.time() >= deadline:
            return False
        await asyncio.sleep(1)


def _subscribers(
    args: argparse.Namespace, count: int, **fields: Any
) -> StreamClientsConfig:
    group = StreamSubscriberGroup(
        count=count,
        keyPrefixes=list(args.key_prefixes),
        areas=set(args.areas),
        senderId="scale-{id}",
        **fields,
    )
    pollers = (
        [
            StreamPollerGroup(
                count=args.pollers,
                keyPrefixes=list(args.key_prefixes),
                senderId="scale-poll-{id}",
            )
        ]
        if args.pollers
        else []
    )
    # No --dut-host: the DUT of the active session.
    dut = (
        DutConnection(host=args.dut_host, port=args.dut_port)
        if args.dut_host
        else DutConnection()
    )
    return StreamClientsConfig(subscribers=[group], pollers=pollers, dut=dut)


async def _start(
    client: Any, args: argparse.Namespace, config: StreamClientsConfig
) -> None:
    await client.startStreamClients(config)
    if not await _wait_subscribed(client, args.settle):
        print(f"warning: not all subscribers subscribed within {args.settle}s")
    await _print_report(client, args.counters, "started")


async def _scenario_steady(client: Any, args: argparse.Namespace) -> None:
    await _start(client, args, _subscribers(args, args.subscribers or 4))
    await asyncio.sleep(args.duration)
    await _print_report(client, args.counters, f"after {args.duration}s")


async def _scenario_restart(client: Any, args: argparse.Namespace) -> None:
    await _start(client, args, _subscribers(args, args.subscribers or 4))
    if args.restart_cmd:
        subprocess.run(shlex.split(args.restart_cmd), check=True)
    else:
        print(f"Restart Open/R on the DUT within {args.duration}s.")
    await asyncio.sleep(args.duration)
    await _print_report(client, args.counters, "after the Open/R restart")


async def _scenario_cold_start(client: Any, args: argparse.Namespace) -> None:
    # The clients start before Open/R serves, as clients that start on a node.
    await client.startStreamClients(_subscribers(args, args.subscribers or 4))
    await asyncio.sleep(args.settle)
    await _print_report(client, args.counters, "started before Open/R")
    if args.start_cmd:
        subprocess.run(shlex.split(args.start_cmd), check=True)
    else:
        print(f"Start Open/R on the DUT within {args.duration}s.")
    await asyncio.sleep(args.duration)
    await _print_report(client, args.counters, "after the Open/R start")


async def _scenario_churn(client: Any, args: argparse.Namespace) -> None:
    if not args.links:
        raise ValueError("churn needs --links localNode:remoteNode ...")
    links = [
        LinkRef(localNode=a, remoteNode=b)
        for a, b in (t.split(":", 1) for t in args.links)
    ]
    await _start(client, args, _subscribers(args, args.subscribers or 4))
    await client.flapLinks(links, args.cycles, args.interval)
    await asyncio.sleep(args.duration)
    await _print_report(client, args.counters, f"after {args.cycles} flap cycles")


async def _scenario_stalled(client: Any, args: argparse.Namespace) -> None:
    await _start(client, args, _subscribers(args, args.subscribers or 4))
    await client.changeStreamSubscribers(build_change([0], stalled=True))
    await asyncio.sleep(args.duration)
    await _print_report(client, args.counters, f"subscriber 0 stalled {args.duration}s")
    # The stalled subscriber reads its end reason after the queued messages.
    await client.changeStreamSubscribers(build_change([0], stalled=False))
    await asyncio.sleep(args.settle)
    await _print_report(client, args.counters, "subscriber 0 resumed")


async def _scenario_cap(client: Any, args: argparse.Namespace) -> None:
    count = args.subscribers or DUT_MAX_SUBSCRIBERS + 4
    await _start(client, args, _subscribers(args, count, reconnectDelayMs=-1))


async def _scenario_gate(client: Any, args: argparse.Namespace) -> None:
    # No buffer and no reads: each admitted subscriber keeps its snapshot slot.
    count = args.subscribers or DUT_MAX_SNAPSHOTS_IN_FLIGHT + 4
    config = _subscribers(args, count, stalled=True, bufferSize=0, reconnectDelayMs=-1)
    await _start(client, args, config)
    await client.changeStreamSubscribers(build_change([], stalled=False))
    await asyncio.sleep(args.settle)
    await _print_report(client, args.counters, "all subscribers resumed")


Scenario = Callable[[Any, argparse.Namespace], Awaitable[None]]


def get_scenarios() -> dict[str, tuple[Scenario, str]]:
    return {
        "steady": (
            _scenario_steady,
            "subscribers and pollers in steady state for --duration",
        ),
        "restart": (
            _scenario_restart,
            "subscribers across an Open/R restart (--restart-cmd or by hand)",
        ),
        "cold-start": (
            _scenario_cold_start,
            "subscribers that start before Open/R (--start-cmd or by hand)",
        ),
        "churn": (
            _scenario_churn,
            "subscribers during link flaps of --links (--cycles, --interval); "
            "needs a session",
        ),
        "stalled": (
            _scenario_stalled,
            "subscriber 0 stalls for --duration, then resumes",
        ),
        "cap": (
            _scenario_cap,
            f"more subscribers than the cap ({DUT_MAX_SUBSCRIBERS}), no retry",
        ),
        "gate": (
            _scenario_gate,
            f"more held snapshots than the gate ({DUT_MAX_SNAPSHOTS_IN_FLIGHT}), "
            "then resume",
        ),
    }


async def run_scenario(client: Any, args: argparse.Namespace) -> None:
    scenario, _ = get_scenarios()[args.scenario]
    try:
        await scenario(client, args)
    finally:
        if not args.keep and (await client.getStreamClientsStats()).running:
            await client.stopStreamClients()


async def cmd_stream_scenario(client: Any, args: argparse.Namespace) -> int:
    await run_scenario(client, args)
    return 0


def stream_handlers() -> dict[str, Handler]:
    return {
        "stream-start": cmd_stream_start,
        "stream-snapshot": cmd_stream_snapshot,
        "stream-recovery": cmd_stream_recovery,
        "stream-arm-expect": cmd_stream_arm_expect,
        "stream-expect": cmd_stream_expect,
        "stream-change": cmd_stream_change,
        "stream-stop": cmd_stream_stop,
        "stream-stats": cmd_stream_stats,
        "stream-scenario": cmd_stream_scenario,
    }


def add_stream_parsers(sub: Any) -> None:
    p_start = sub.add_parser(
        "stream-start", help="Start KvStore stream clients from a YAML config"
    )
    p_start.add_argument("--config", required=True, help="Path to YAML config file")

    p_snapshot = sub.add_parser(
        "stream-snapshot", help="Print an initial KvStore snapshot as JSON"
    )
    p_snapshot.add_argument("--subscriber", type=int, required=True)
    p_recovery = sub.add_parser(
        "stream-recovery", help="Print the subscriber's overflow recovery result"
    )
    p_recovery.add_argument("--subscriber", type=int, required=True)

    p_arm = sub.add_parser("stream-arm-expect", help="Arm a live KvStore expectation")
    p_arm.add_argument("--config", required=True, help="Path to expectation YAML")
    p_expect = sub.add_parser("stream-expect", help="Wait for a KvStore expectation")
    p_expect.add_argument("--subscriber", type=int, required=True)
    p_expect.add_argument(
        "--id", type=int, required=True, help="ID from stream-arm-expect"
    )

    p_change = sub.add_parser("stream-change", help="Change stream subscribers")
    p_change.add_argument(
        "--ids", type=int, nargs="*", default=[], help="Subscriber ids (default: all)"
    )
    p_change.add_argument("--read-delay", type=int, help="Delay per message (ms)")
    p_change.add_argument("--buffer", type=int, help="Buffer size, next subscription")
    stall = p_change.add_mutually_exclusive_group()
    stall.add_argument(
        "--stall",
        dest="stalled",
        action="store_const",
        const=True,
        help="Stop reading: the client grants no credit",
    )
    stall.add_argument(
        "--resume",
        dest="stalled",
        action="store_const",
        const=False,
        help="Read again",
    )
    lifecycle = p_change.add_mutually_exclusive_group()
    lifecycle.add_argument(
        "--reconnect", action="store_true", help="Cancel the stream, subscribe again"
    )
    lifecycle.add_argument(
        "--cancel", action="store_true", help="Cancel one subscriber without retry"
    )
    lifecycle.add_argument(
        "--recover-on-same-connection",
        action="store_true",
        help="Probe and resubscribe one subscriber on its retained channel",
    )

    sub.add_parser("stream-stop", help="Stop the stream clients")

    for name, help_text in (
        ("stream-stats", "Print stream client stats and DUT counters"),
        ("stream-scenario", "Run a stream scenario"),
    ):
        p = sub.add_parser(name, help=help_text)
        p.add_argument(
            "--counters",
            default=DEFAULT_COUNTER_REGEX,
            help=f"DUT counter regex (default: {DEFAULT_COUNTER_REGEX})",
        )
        if name == "stream-scenario":
            _add_scenario_arguments(p)


def _add_scenario_arguments(p: argparse.ArgumentParser) -> None:
    scenarios = get_scenarios()
    p.add_argument(
        "scenario",
        choices=sorted(scenarios),
        help="; ".join(
            f"{name}: {text}" for name, (_, text) in sorted(scenarios.items())
        ),
    )
    p.add_argument("--subscribers", type=int, help="Subscriber count")
    p.add_argument("--pollers", type=int, default=0, help="Poller count (default: 0)")
    p.add_argument(
        "--key-prefixes", nargs="*", default=[], help="Key prefixes (default: all)"
    )
    p.add_argument("--areas", nargs="*", default=["0"], help="Areas (default: 0)")
    p.add_argument(
        "--duration", type=float, default=60, help="Load phase (s, default: 60)"
    )
    p.add_argument(
        "--settle", type=float, default=10, help="Settle wait (s, default: 10)"
    )
    p.add_argument(
        "--dut-host", help="DUT of the stream clients (default: the session DUT)"
    )
    p.add_argument(
        "--dut-port", type=int, default=2018, help="DUT control port (default: 2018)"
    )
    p.add_argument("--restart-cmd", help="restart: command that restarts Open/R")
    p.add_argument("--start-cmd", help="cold-start: command that starts Open/R")
    p.add_argument("--links", nargs="*", default=[], help="churn: localNode:remoteNode")
    p.add_argument("--cycles", type=int, default=5, help="churn: flap cycles")
    p.add_argument(
        "--interval", type=int, default=1000, help="churn: flap interval (ms)"
    )
    p.add_argument(
        "--keep", action="store_true", help="Leave the stream clients running"
    )
