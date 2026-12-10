# Copyright Materialize, Inc. and contributors. All rights reserved.
#
# Use of this software is governed by the Business Source License
# included in the LICENSE file at the root of this repository.
#
# As of the Change Date specified in that file, in accordance with
# the Business Source License, use of this software will be governed
# by the Apache License, Version 2.0.

"""
Reproduces Kafka sink stalls caused by SASL re-authentication (KIP-368).

One broker serves two SASL/PLAIN listeners, both advertised through
kafka_proxy.py so that every broker connection carries `--latency-ms`. The
reauth listener hands clients a session lifetime of `--reauth-ms`, and
librdkafka re-authenticates each connection at 90% of it. The proxy holds each
re-authentication request for `--reauth-delay-ms`, standing in for a broker
that is slow to re-authenticate. The control listener hands out
no lifetime. One sink per listener reads the same table under steady insert
load, and a read_committed consumer stamps each record on arrival. The report
lines up per-record latency with the REAUTH transitions in librdkafka's debug
log.

A manual tool, not run in CI.
"""

import json
import re
import statistics
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC, datetime

from materialize.mzcompose.composition import Composition, WorkflowArgumentParser
from materialize.mzcompose.service import Service
from materialize.mzcompose.services.kafka import Kafka
from materialize.mzcompose.services.materialized import Materialized
from materialize.util import PropagatingThread


@dataclass(frozen=True)
class Sink:
    name: str
    listener: str
    port: int


REAUTH = Sink("reauth_on", "sasl_reauth", 9095)
CONTROL = Sink("reauth_off", "sasl_noreauth", 9096)
SINKS = [REAUTH, CONTROL]

DEFAULT_REAUTH_MS = 60_000
# Covers the console consumer's JVM startup, so the first records it stamps
# are not inflated.
CONSUMER_WARMUP_S = 15
CONSUMER_DRAIN_S = 30
# Records inserted in this window around a REAUTH transition are attributed
# to it.
REAUTH_WINDOW_MS = (-1_000, 3_000)
PROXY = "kafkaproxy"


def kafka(reauth_ms: int) -> Kafka:
    reauth_env = REAUTH.listener.upper().replace("_", "__")
    return Kafka(
        # Lowercase listener names, for the reason given in
        # test/kafka-auth/mzcompose.py.
        advertised_listeners=[
            "plaintext://kafka:9092",
            *(f"{s.listener}://{PROXY}:{s.port}" for s in SINKS),
        ],
        environment_extra=[
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP=CONTROLLER:PLAINTEXT,plaintext:PLAINTEXT,"
            + ",".join(f"{s.listener}:SASL_PLAINTEXT" for s in SINKS),
            "KAFKA_INTER_BROKER_LISTENER_NAME=plaintext",
            "KAFKA_SASL_ENABLED_MECHANISMS=PLAIN",
            "KAFKA_OPTS=-Djava.security.auth.login.config=/etc/kafka/jaas.config",
            # The broker accepts this per listener and per listener and
            # mechanism. `check_session_lifetimes` verifies what clients get.
            f"KAFKA_LISTENER_NAME_{reauth_env}_CONNECTIONS_MAX_REAUTH_MS={reauth_ms}",
            f"KAFKA_LISTENER_NAME_{reauth_env}_PLAIN_CONNECTIONS_MAX_REAUTH_MS={reauth_ms}",
        ],
        volumes=["./kafka.jaas.config:/etc/kafka/jaas.config"],
    )


def kafka_proxy(latency_ms: int, reauth_delay_ms: int) -> Service:
    return Service(
        name=PROXY,
        config={
            # renovate: datasource=docker depName=python versioning=docker
            "image": "python:3.15-slim@sha256:08a4c22c92b79ec821a7ad49768480039ee5b7accac3955228e75366e30abc8e",
            "volumes": ["./kafka_proxy.py:/app/kafka_proxy.py"],
            "command": [
                "python3",
                "-u",
                "/app/kafka_proxy.py",
                *(f"--route={s.port}:kafka:{s.port}" for s in SINKS),
                f"--latency-ms={latency_ms}",
                f"--reauth-delay-ms={reauth_delay_ms}",
            ],
            "healthcheck": {
                "test": [
                    "CMD",
                    "python3",
                    "-c",
                    f"import socket; socket.create_connection(('localhost', {REAUTH.port}))",
                ],
                "interval": "1s",
                "start_period": "30s",
            },
        },
    )


SERVICES = [
    kafka(DEFAULT_REAUTH_MS),
    kafka_proxy(0, 0),
    Materialized(
        # clusterd fixes librdkafka's `debug` option per client from its
        # startup filter. The `log_filter` default it receives from
        # environmentd replaces that filter at runtime, so it must keep
        # librdkafka at debug too.
        environment_extra=["MZ_STARTUP_LOG_FILTER=info,librdkafka=debug"],
        additional_system_parameter_defaults={"log_filter": "info,librdkafka=debug"},
    ),
]


@dataclass(frozen=True)
class LogEvent:
    ts_ms: float
    broker: str
    port: int | None
    kind: str
    detail: str


@dataclass(frozen=True)
class Record:
    insert_ms: int
    latency_ms: int


LOG_TS = re.compile(r"(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d+)?Z")
ANSI = re.compile(r"\x1b\[[0-9;]*m")
# librdkafka gives the transaction coordinator its own connection, logged as
# `TxnCoordinator` or `TxnCoordinator/<id>` without the broker's address. Log
# lines do not name the client instance either, so both producers'
# coordinator lines look alike. Only the reauth listener hands out a session
# lifetime, so every REAUTH transition belongs to the reauth sink.
BROKER = re.compile(rf"\w+://{PROXY}:(\d+)/\w+|TxnCoordinator")
PATTERNS = {
    "lifetime": re.compile(r"Received session lifetime (\d+) ms"),
    "state": re.compile(r"Broker changed state (\w+ -> \w+)"),
    "coord": re.compile(r"Transaction coordinator is now (up|down)"),
}


def workflow_default(c: Composition, parser: WorkflowArgumentParser) -> None:
    parser.add_argument(
        "--reauth-ms",
        type=int,
        default=DEFAULT_REAUTH_MS,
        help="session lifetime the reauth listener hands out",
    )
    parser.add_argument(
        "--latency-ms",
        type=int,
        default=6,
        help="latency the proxy adds in each direction, 6 gives a us-east-1 to us-east-2 RTT",
    )
    parser.add_argument(
        "--reauth-delay-ms",
        type=int,
        default=5_000,
        help="how long the proxy holds each re-authentication request",
    )
    parser.add_argument(
        "--duration", type=int, default=360, help="seconds of insert load"
    )
    parser.add_argument("--rate", type=float, default=10.0, help="inserts per second")
    args = parser.parse_args()

    c.down(destroy_volumes=True)
    with c.override(
        kafka(args.reauth_ms), kafka_proxy(args.latency_ms, args.reauth_delay_ms)
    ):
        c.up("kafka", PROXY, "materialized")
        create_sinks(c)
        check_session_lifetimes(c, args.reauth_ms)

        consume_s = CONSUMER_WARMUP_S + args.duration + CONSUMER_DRAIN_S
        consumers = {
            sink.name: PropagatingThread(target=consume, args=(c, sink.name, consume_s))
            for sink in SINKS
        }
        for consumer in consumers.values():
            consumer.start()
        time.sleep(CONSUMER_WARMUP_S)
        load_start_ms = time.time() * 1000
        inserted = insert_load(c, args.duration, args.rate)
        records = {name: consumer.join() for name, consumer in consumers.items()}
        events = librdkafka_events(c)

    print(
        f"\n{inserted} inserts over {args.duration}s, reauth-ms={args.reauth_ms}, "
        f"latency-ms={args.latency_ms} each way, "
        f"reauth-delay-ms={args.reauth_delay_ms}"
    )
    report(events, records, load_start_ms, inserted)


def create_sinks(c: Composition) -> None:
    c.sql("""
        CREATE SECRET kafka_password AS 'sekurity';
        CREATE TABLE t (id bigint, ts_ms bigint);
    """)
    for sink in SINKS:
        c.sql(f"""
            CREATE CONNECTION {sink.name}_conn TO KAFKA (
                BROKER '{PROXY}:{sink.port}',
                SECURITY PROTOCOL SASL_PLAINTEXT,
                SASL MECHANISMS 'PLAIN',
                SASL USERNAME 'materialize',
                SASL PASSWORD SECRET kafka_password
            );
            CREATE SINK {sink.name} IN CLUSTER quickstart FROM t
                INTO KAFKA CONNECTION {sink.name}_conn (TOPIC '{sink.name}')
                FORMAT JSON ENVELOPE DEBEZIUM;
        """)
    names = ", ".join(f"'{s.name}'" for s in SINKS)
    for _ in range(120):
        statuses = c.sql_query(
            f"SELECT status FROM mz_internal.mz_sink_statuses WHERE name IN ({names})"
        )
        if len(statuses) == len(SINKS) and all(s == "running" for (s,) in statuses):
            return
        time.sleep(1)
    raise RuntimeError(f"sinks not running: {statuses}")


def check_session_lifetimes(c: Composition, reauth_ms: int) -> None:
    lifetimes = {
        (e.port, int(e.detail)) for e in librdkafka_events(c) if e.kind == "lifetime"
    }
    if (REAUTH.port, reauth_ms) not in lifetimes or any(
        port == CONTROL.port or ms != reauth_ms for port, ms in lifetimes
    ):
        raise RuntimeError(
            f"expected session lifetime {reauth_ms}ms on port {REAUTH.port} only, "
            f"librdkafka logged (port, ms) {lifetimes}"
        )


def consume(c: Composition, topic: str, seconds: int) -> list[Record]:
    """Reads `topic` read_committed for `seconds`, stamping each record on arrival."""
    # Kafka's and environmentd's containers share the Docker VM's clock, so
    # arrival stamps and the inserted `now()` are comparable.
    output = c.exec(
        "kafka",
        "bash",
        "-c",
        f"timeout {seconds} kafka-console-consumer --bootstrap-server kafka:9092"
        f" --topic {topic} --from-beginning --isolation-level read_committed"
        " --consumer-property fetch.max.wait.ms=50 2>/dev/null"
        ' | while IFS= read -r line; do echo "$(date +%s%3N) $line"; done',
        capture=True,
    ).stdout
    records = []
    for line in output.splitlines():
        arrival, _, value = line.partition(" ")
        try:
            insert_ms = json.loads(value)["after"]["ts_ms"]
        except (json.JSONDecodeError, KeyError, TypeError):
            continue
        records.append(Record(insert_ms, int(arrival) - insert_ms))
    return sorted(records, key=lambda r: r.insert_ms)


def insert_load(c: Composition, duration: int, rate: float) -> int:
    cursor = c.sql_cursor()
    start = time.monotonic()
    i = 0
    while time.monotonic() < start + duration:
        cursor.execute(
            f"INSERT INTO t VALUES ({i}, (extract(epoch FROM now()) * 1000)::int8)".encode()
        )
        i += 1
        time.sleep(max(0.0, start + i / rate - time.monotonic()))
    return i


def librdkafka_events(c: Composition) -> list[LogEvent]:
    events = []
    with tempfile.TemporaryFile("w+") as logs:
        c.invoke(
            "logs",
            "--no-color",
            "--no-log-prefix",
            "materialized",
            capture=logs,
            silent=True,
        )
        logs.seek(0)
        for line in logs:
            if "librdkafka" not in line:
                continue
            line = ANSI.sub("", line)
            ts, broker = LOG_TS.search(line), BROKER.search(line)
            if ts is None or broker is None:
                continue
            for kind, pattern in PATTERNS.items():
                if m := pattern.search(line):
                    events.append(
                        LogEvent(
                            ts_ms=parse_ts_ms(ts),
                            broker=broker.group(0),
                            port=int(broker.group(1)) if broker.group(1) else None,
                            kind=kind,
                            detail=m.group(1),
                        )
                    )
    return sorted(events, key=lambda e: e.ts_ms)


def parse_ts_ms(m: re.Match[str]) -> float:
    whole = datetime.fromisoformat(m.group(1)).replace(tzinfo=UTC).timestamp()
    frac = float(m.group(2)) if m.group(2) else 0.0
    return (whole + frac) * 1000


@dataclass(frozen=True)
class Reauth:
    start: LogEvent
    window_ms: float | None
    txn_coordinator: bool


def reauths_during_load(events: list[LogEvent], load_start_ms: float) -> list[Reauth]:
    """Pairs each UP -> REAUTH transition with the broker's next return to UP."""
    reauths = []
    pending: dict[str, LogEvent] = {}
    coord_down: set[str] = set()
    for e in events:
        if e.ts_ms < load_start_ms:
            continue
        if e.kind == "state" and e.detail.endswith("-> REAUTH"):
            pending[e.broker] = e
            coord_down.discard(e.broker)
        elif e.kind == "coord" and e.detail == "down" and e.broker in pending:
            coord_down.add(e.broker)
        elif e.kind == "state" and e.detail.endswith("-> UP"):
            if start := pending.pop(e.broker, None):
                reauths.append(
                    Reauth(start, e.ts_ms - start.ts_ms, e.broker in coord_down)
                )
    reauths.extend(Reauth(s, None, s.broker in coord_down) for s in pending.values())
    return sorted(reauths, key=lambda r: r.start.ts_ms)


def spike_episodes(recs: list[Record], threshold_ms: float) -> list[list[Record]]:
    """Groups records over `threshold_ms` whose inserts are at most 1s apart."""
    episodes: list[list[Record]] = []
    for r in recs:
        if r.latency_ms <= threshold_ms:
            continue
        if episodes and r.insert_ms - episodes[-1][-1].insert_ms <= 1_000:
            episodes[-1].append(r)
        else:
            episodes.append([r])
    return episodes


def report(
    events: list[LogEvent],
    records: dict[str, list[Record]],
    load_start_ms: float,
    inserted: int,
) -> None:
    def rel(ms: float) -> str:
        return f"{(ms - load_start_ms) / 1000:+8.2f}s"

    p50s = {}
    for name, recs in records.items():
        if len(recs) < 2:
            raise RuntimeError(f"{name}: consumer received {len(recs)} records")
        latencies = [r.latency_ms for r in recs]
        pct = statistics.quantiles(latencies, n=100)
        p50s[name] = pct[49]
        print(
            f"{name:>10}: {len(recs)} records, latency p50 {pct[49]:.0f}ms "
            f"p99 {pct[98]:.0f}ms max {max(latencies)}ms"
        )
        if len(recs) < inserted:
            print(
                f"{'':>10}  WARNING: {inserted - len(recs)} records never arrived. "
                "The sink fell behind the load, so latencies measure backlog, "
                "not stalls. Lower --rate."
            )

    reauths = reauths_during_load(events, load_start_ms)
    print(f"\nREAUTH transitions during load: {len(reauths)}")
    last: dict[str, float] = {}
    for r in reauths:
        lo = r.start.ts_ms + REAUTH_WINDOW_MS[0]
        hi = r.start.ts_ms + REAUTH_WINDOW_MS[1]
        maxes = ", ".join(
            f"{name} max "
            f"{max((x.latency_ms for x in recs if lo <= x.insert_ms <= hi), default=0)}ms"
            for name, recs in records.items()
        )
        since = (
            f"{(r.start.ts_ms - last[r.start.broker]) / 1000:.1f}s after previous"
            if r.start.broker in last
            else "first"
        )
        last[r.start.broker] = r.start.ts_ms
        window = "never closed" if r.window_ms is None else f"{r.window_ms:.0f}ms"
        coord = ", txn coordinator went down" if r.txn_coordinator else ""
        print(
            f"  {rel(r.start.ts_ms)} {r.start.broker} ({since}): "
            f"window {window}{coord}. {maxes}"
        )

    starts = [r.start.ts_ms for r in reauths]
    print("\nLatency spikes over max(2x p50, p50 + 200ms):")
    for name, recs in records.items():
        threshold = max(2 * p50s[name], p50s[name] + 200)
        episodes = spike_episodes(recs, threshold)
        print(f"  {name}: {len(episodes)} episodes over {threshold:.0f}ms")
        for ep in episodes:
            worst = max(r.latency_ms for r in ep)
            nearest = min(starts, key=lambda t: abs(t - ep[0].insert_ms), default=None)
            near = (
                "no REAUTH during load"
                if nearest is None
                else f"nearest REAUTH {(ep[0].insert_ms - nearest) / 1000:+.2f}s away"
            )
            print(
                f"    {rel(ep[0].insert_ms)} {len(ep)} records, max {worst}ms, {near}"
            )
