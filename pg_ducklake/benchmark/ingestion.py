#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["psycopg[binary]>=3.2"]
# ///
"""Small-transaction ingestion benchmark for DuckLake tables.

Compares three write tiers on the same workload:
  volatile  ducklake.volatile_buffer = true, flushed periodically
  inlined   DuckLake data inlining (inlined inserts and deletes), flushed periodically
  vanilla   data_inlining_row_limit = 0, every transaction writes files

Workloads:
  append    each transaction inserts --batch rows
  upsert    each transaction deletes --batch existing keys and re-inserts them

A transaction that fails is retried on a new connection up to 20 times and then
counted as failed. Clients never touch the same keys, so every retry is a
commit conflict of the write tier itself.

Every run gets a fresh PostgreSQL instance under --workdir.

  ./ingestion.py --pg-config ../../pg-18/bin/pg_config --duration 20 --clients 4
"""

import argparse
import json
import os
import random
import shutil
import statistics
import subprocess
import tempfile
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path

import psycopg

MODES = ["volatile", "inlined", "vanilla"]
WORKLOADS = ["append", "upsert"]
PAYLOAD = "x" * 64
MAX_RETRIES = 20


@dataclass
class Stats:
    latencies: list[float] = field(default_factory=list)
    retries: int = 0
    failed: int = 0
    errors: dict[str, int] = field(default_factory=dict)

    def record_error(self, exc: Exception) -> None:
        key = str(exc).splitlines()[0][:120]
        self.errors[key] = self.errors.get(key, 0) + 1


class Instance:
    def __init__(self, pg_config: str, workdir: Path, port: int):
        self.bindir = Path(subprocess.check_output([pg_config, "--bindir"], text=True).strip())
        self.datadir = workdir / "pgdata"
        self.port = port
        self.dsn = f"host=localhost port={port} dbname=postgres"

    def start(self) -> None:
        subprocess.run(
            [self.bindir / "initdb", "-D", self.datadir, "--no-locale", "-E", "UTF8", "-A", "trust"],
            check=True,
            stdout=subprocess.DEVNULL,
        )
        with open(self.datadir / "postgresql.conf", "a") as conf:
            conf.write(
                f"""
port = {self.port}
shared_preload_libraries = 'pg_ducklake'
ducklake.maintenance_enabled = false
max_connections = 200
shared_buffers = 1GB
"""
            )
        subprocess.run(
            [self.bindir / "pg_ctl", "-D", self.datadir, "-l", self.datadir / "server.log", "-w", "start"],
            check=True,
            stdout=subprocess.DEVNULL,
        )

    def stop(self) -> None:
        subprocess.run(
            [self.bindir / "pg_ctl", "-D", self.datadir, "-m", "fast", "-w", "stop"],
            check=False,
            stdout=subprocess.DEVNULL,
        )


def connect(dsn: str) -> psycopg.Connection:
    return psycopg.connect(dsn, autocommit=True)


def setup(dsn: str, mode: str, workload: str, args: argparse.Namespace) -> None:
    with connect(dsn) as conn:
        conn.execute("CREATE EXTENSION pg_ducklake")
        options = " WITH (ducklake.volatile_buffer = true)" if mode == "volatile" else ""
        conn.execute(f"CREATE TABLE bench (id bigint, ts timestamptz, payload text) USING ducklake{options}")
        if mode == "inlined":
            conn.execute(f"CALL ducklake.set_option('data_inlining_row_limit', {args.inline_limit}, 'bench'::regclass)")
        elif mode == "vanilla":
            conn.execute("CALL ducklake.set_option('data_inlining_row_limit', 0, 'bench'::regclass)")
        if workload == "upsert":
            conn.execute(
                f"INSERT INTO bench SELECT g, now(), '{PAYLOAD}' FROM generate_series(0, {args.preload - 1}) g"
            )
            flush(conn, mode)


def flush(conn: psycopg.Connection, mode: str) -> None:
    if mode == "volatile":
        conn.execute("CALL ducklake.flush_volatile_buffer('bench')")
    elif mode == "inlined":
        conn.execute("SELECT * FROM ducklake.flush_inlined_data('bench'::regclass)").fetchall()


def values_clause(rows: int) -> str:
    return ", ".join(["(%s, now(), %s)"] * rows)


def writer(dsn: str, workload: str, client: int, args: argparse.Namespace, deadline: float, stats: Stats) -> None:
    rng = random.Random(client)
    insert = f"INSERT INTO bench VALUES {values_clause(args.batch)}"
    next_id = args.preload + client
    conn = connect(dsn)
    try:
        while time.monotonic() < deadline:
            if workload == "append":
                ids = [next_id + i * args.clients for i in range(args.batch)]
                next_id += args.batch * args.clients
            else:
                # Each client owns the keys congruent to it, so clients never touch the same row.
                slots = rng.sample(range(args.preload // args.clients), args.batch)
                ids = [slot * args.clients + client for slot in slots]
            params = [value for row_id in ids for value in (row_id, PAYLOAD)]

            started = time.monotonic()
            committed = False
            for _ in range(MAX_RETRIES):
                try:
                    if workload == "append":
                        conn.execute(insert, params)
                    else:
                        with conn.transaction():
                            conn.execute("DELETE FROM bench WHERE id = ANY(%s::bigint[])", (ids,))
                            conn.execute(insert, params)
                    committed = True
                    break
                except psycopg.Error as exc:
                    # A failed COMMIT leaves the transaction open and aborted; a new session is the simplest reset.
                    conn.close()
                    conn = connect(dsn)
                    stats.retries += 1
                    stats.record_error(exc)
            if committed:
                stats.latencies.append(time.monotonic() - started)
            else:
                stats.failed += 1
    finally:
        conn.close()


def flusher(dsn: str, mode: str, args: argparse.Namespace, deadline: float, stats: Stats) -> None:
    if mode == "vanilla" or args.flush_every <= 0:
        return
    while time.monotonic() + args.flush_every < deadline:
        time.sleep(args.flush_every)
        started = time.monotonic()
        try:
            with connect(dsn) as conn:
                flush(conn, mode)
            stats.latencies.append(time.monotonic() - started)
        except psycopg.Error as exc:
            stats.retries += 1
            stats.record_error(exc)


def timed_query(conn: psycopg.Connection, query: str) -> tuple[float, object]:
    started = time.monotonic()
    value = conn.execute(query).fetchone()[0]
    return time.monotonic() - started, value


def metadata_count(conn: psycopg.Connection, table: str) -> int:
    return conn.execute(
        f"""
        SELECT count(*) FROM ducklake.{table} f
        JOIN ducklake.ducklake_table t USING (table_id)
        WHERE t.table_name = 'bench' AND f.end_snapshot IS NULL
        """
    ).fetchone()[0]


def percentile(values: list[float], fraction: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(len(ordered) * fraction))]


def run(mode: str, workload: str, args: argparse.Namespace, workdir: Path) -> dict:
    instance = Instance(args.pg_config, workdir, args.port)
    instance.start()
    try:
        setup(instance.dsn, mode, workload, args)

        writer_stats = [Stats() for _ in range(args.clients)]
        flush_stats = Stats()
        started = time.monotonic()
        deadline = started + args.duration
        threads = [
            threading.Thread(target=writer, args=(instance.dsn, workload, client, args, deadline, writer_stats[client]))
            for client in range(args.clients)
        ]
        threads.append(threading.Thread(target=flusher, args=(instance.dsn, mode, args, deadline, flush_stats)))
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        elapsed = time.monotonic() - started

        latencies = [latency for stats in writer_stats for latency in stats.latencies]
        errors: dict[str, int] = {}
        for stats in writer_stats + [flush_stats]:
            for message, count in stats.errors.items():
                errors[message] = errors.get(message, 0) + count

        with connect(instance.dsn) as conn:
            read_unflushed, rows = timed_query(conn, "SELECT count(*) FROM bench")
            final_flush_started = time.monotonic()
            flush(conn, mode)
            final_flush = time.monotonic() - final_flush_started
            read_flushed, rows_after_flush = timed_query(conn, "SELECT count(*) FROM bench")
            expected = args.preload if workload == "upsert" else len(latencies) * args.batch
            result = {
                "workload": workload,
                "mode": mode,
                "txn_per_s": len(latencies) / elapsed,
                "rows_per_s": len(latencies) * args.batch / elapsed,
                "p50_ms": statistics.median(latencies) * 1000,
                "p99_ms": percentile(latencies, 0.99) * 1000,
                "max_ms": max(latencies) * 1000,
                "retries": sum(stats.retries for stats in writer_stats),
                "failed": sum(stats.failed for stats in writer_stats),
                "flushes": len(flush_stats.latencies),
                "flush_failures": flush_stats.retries,
                "flush_avg_ms": statistics.mean(flush_stats.latencies) * 1000 if flush_stats.latencies else 0.0,
                "final_flush_ms": final_flush * 1000,
                "count_unflushed_ms": read_unflushed * 1000,
                "count_flushed_ms": read_flushed * 1000,
                "data_files": metadata_count(conn, "ducklake_data_file"),
                "delete_files": metadata_count(conn, "ducklake_delete_file"),
                "snapshots": conn.execute("SELECT count(*) FROM ducklake.ducklake_snapshot").fetchone()[0],
                "rows_ok": rows == expected and rows_after_flush == expected,
                "errors": errors,
            }
        return result
    finally:
        instance.stop()


COLUMNS = [
    ("workload", "{}"),
    ("mode", "{}"),
    ("txn_per_s", "{:.0f}"),
    ("rows_per_s", "{:.0f}"),
    ("p50_ms", "{:.2f}"),
    ("p99_ms", "{:.2f}"),
    ("max_ms", "{:.0f}"),
    ("retries", "{}"),
    ("failed", "{}"),
    ("flushes", "{}"),
    ("flush_failures", "{}"),
    ("flush_avg_ms", "{:.0f}"),
    ("final_flush_ms", "{:.0f}"),
    ("count_unflushed_ms", "{:.1f}"),
    ("count_flushed_ms", "{:.1f}"),
    ("data_files", "{}"),
    ("delete_files", "{}"),
    ("snapshots", "{}"),
    ("rows_ok", "{}"),
]


def print_table(results: list[dict]) -> None:
    rows = [[name for name, _ in COLUMNS]]
    rows += [[fmt.format(result[name]) for name, fmt in COLUMNS] for result in results]
    widths = [max(len(row[i]) for row in rows) for i in range(len(COLUMNS))]
    for row in rows:
        print("  ".join(cell.rjust(width) for cell, width in zip(row, widths)))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--pg-config", default=os.environ.get("PG_CONFIG", "pg_config"))
    parser.add_argument("--workdir", type=Path, help="parent directory for instances (default: a temp dir)")
    parser.add_argument("--port", type=int, default=54877)
    parser.add_argument("--duration", type=float, default=20, help="seconds of writes per run")
    parser.add_argument("--clients", type=int, default=1)
    parser.add_argument("--batch", type=int, default=10, help="rows per transaction")
    parser.add_argument("--preload", type=int, default=100_000, help="rows loaded before the upsert workload")
    parser.add_argument("--flush-every", type=float, default=5, help="seconds between flushes; 0 disables")
    parser.add_argument("--inline-limit", type=int, default=1000, help="data_inlining_row_limit of the inlined mode")
    parser.add_argument("--modes", nargs="+", choices=MODES, default=MODES)
    parser.add_argument("--workloads", nargs="+", choices=WORKLOADS, default=WORKLOADS)
    parser.add_argument("--json", type=Path, help="also write results as JSON")
    args = parser.parse_args()
    args.preload -= args.preload % args.clients

    parent = args.workdir or Path(tempfile.mkdtemp(prefix="ducklake_bench_"))
    parent.mkdir(parents=True, exist_ok=True)
    results = []
    try:
        for workload in args.workloads:
            for mode in args.modes:
                workdir = parent / f"{workload}_{mode}"
                shutil.rmtree(workdir, ignore_errors=True)
                workdir.mkdir()
                result = run(mode, workload, args, workdir)
                results.append(result)
                print_table([result])
                for message, count in result["errors"].items():
                    print(f"    {count}x {message}")
                shutil.rmtree(workdir, ignore_errors=True)
    finally:
        if not args.workdir:
            shutil.rmtree(parent, ignore_errors=True)

    print()
    print_table(results)
    if args.json:
        args.json.write_text(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
