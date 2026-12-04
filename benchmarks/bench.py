"""Benchmark: pointwise online writes vs bulk import vs sort-then-merge.

    python3 -m benchmarks.bench

Reports, for the same candidate records:

* committed rows and final-state equality (the correctness axis);
* WAL bytes and fsync count (the cost axis);
* wall time for each strategy, including the staging round.

The online path fsyncs once per row; the bulk path fsyncs once per shard plus
one per progress/marker write; sort-then-merge costs neither.  With duplicates
in the source the bulk path additionally drops losing candidates instead of
logging and replaying them.
"""

from __future__ import annotations

import shutil
import statistics
import tempfile
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Sequence

from tablesim import Engine, ImportChannel
from tablesim.fuzz import generate_workload, merged_result, online_result
from tablesim.model import Record, Row, canonical_batch, resolve


@dataclass
class Measurement:
    name: str
    seconds: float
    final_state: Dict[str, tuple]
    wal_bytes: int
    fsyncs: int
    batches: int
    rows_offered: int
    rows_committed: int


def _measure(name: str, root: Path, records: Sequence[Record], action) -> Measurement:
    root.mkdir(parents=True, exist_ok=True)
    stats: Dict[str, int] = {}
    start = time.perf_counter()
    state = action(root, stats)
    seconds = time.perf_counter() - start
    wal = root / "table.wal"
    return Measurement(
        name=name,
        seconds=seconds,
        final_state=state,
        wal_bytes=wal.stat().st_size if wal.exists() else 0,
        fsyncs=stats.get("fsyncs", 0),
        batches=stats.get("batches", 0),
        rows_offered=stats.get("offered", 0),
        rows_committed=stats.get("committed", 0),
    )


def run_online(root: Path, records: Sequence[Record], stats: Dict[str, int]) -> Dict[str, tuple]:
    eng = Engine.open(root / "table.wal")
    for rec in records:
        eng.txn_write(rec.key, rec.value, rec.version)
    stats.update(fsyncs=eng.counters["wal_fsyncs"],
                 batches=eng.counters["txn_batches"],
                 offered=eng.counters["txn_rows_offered"],
                 committed=eng.counters["txn_rows_committed"])
    state = eng.snapshot()
    eng.close()
    return state


def run_bulk(root: Path, records: Sequence[Record], stats: Dict[str, int], shards: int) -> Dict[str, tuple]:
    from tablesim.model import make_range_shards

    eng = Engine.open(root / "table.wal")
    ch = ImportChannel(eng, root / "import")
    staged = make_range_shards(records, "A", "Z", shards)
    ch.stage(staged)
    ch.publish()
    stats.update(fsyncs=eng.counters["wal_fsyncs"],
                 batches=eng.counters["txn_batches"],
                 offered=ch.counters["publish_records_offered"],
                 committed=eng.counters["txn_rows_committed"])
    state = eng.snapshot()
    eng.close()
    return state


def run_merge(root: Path, records: Sequence[Record], stats: Dict[str, int]) -> Dict[str, tuple]:
    state: Dict[str, Row] = {}
    offered = 0
    for rec in records:
        offered += 1
        state[rec.key] = resolve(state.get(rec.key), rec)
    stats.update(fsyncs=0, batches=0, offered=offered,
                 committed=sum(1 for _ in state))
    return {k: (r.value, r.version, r.origin) for k, r in state.items()}


def bench_one(n_records: int, shards: int, dup_ratio: float, repeats: int = 1) -> None:
    n_dup = int(n_records * dup_ratio)
    workload = generate_workload(99, n_records=n_records, n_shards=shards, n_dup_keys=n_dup)
    base = Path(tempfile.mkdtemp(prefix="tablesim-bench-"))
    try:
        rows = []
        for name, action in (
            ("online", lambda r, s: run_online(r, workload.records, s)),
            ("bulk", lambda r, s: run_bulk(r, workload.records, s, shards)),
            ("sort-merge", lambda r, s: run_merge(r, workload.records, s)),
        ):
            times = []
            m = None
            for i in range(repeats):
                m = _measure(name, base / f"{name}-{i}", workload.records, action)
                times.append(m.seconds)
            m.seconds = statistics.median(times)
            rows.append(m)

        # Origin is audit metadata (which channel wrote the winning row); the
        # state comparison must use value+version only.
        def normalized(state):
            return {k: v[:2] for k, v in state.items()}

        same = all(normalized(r.final_state) == normalized(rows[0].final_state)
                   for r in rows)
        expected = online_result(workload.records)
        origins = sorted({v[2] for r in rows for v in r.final_state.values()})
        print(f"\norigins present: {origins}")
        print(f"{n_records} source records, {shards} shards, {n_dup} duplicate keys "
              f"({len(expected)} distinct keys); state matches online: {same}")
        print(f"{'strategy':<12}{'seconds':>9}{'wal bytes':>12}{'fsyncs':>8}"
              f"{'batches':>9}{'offered':>9}{'written':>9}")
        for r in rows:
            print(f"{r.name:<12}{r.seconds:>9.3f}{r.wal_bytes:>12}{r.fsyncs:>8}"
                  f"{r.batches:>9}{r.rows_offered:>9}{r.rows_committed:>9}")
        bulk = rows[1]
        online = rows[0]
        if online.wal_bytes:
            print(f"bulk WAL bytes vs online: "
                  f"{100.0 * bulk.wal_bytes / online.wal_bytes:.1f}%")
        if online.fsyncs:
            print(f"bulk fsyncs vs online:    "
                  f"{100.0 * bulk.fsyncs / online.fsyncs:.1f}%")
    finally:
        shutil.rmtree(base, ignore_errors=True)


def main() -> None:
    import os

    if os.environ.get("TABLESIM_NODURABLE") == "1":
        import tablesim.engine as _e

        _orig = _e.Engine.open
        _e.Engine.open = classmethod(lambda cls, path, durable=True, fault=None: _orig.__func__(cls, path, durable=False, fault=fault))
    for n, shards in ((300, 8), (2000, 16)):
        bench_one(n, shards, dup_ratio=0.2)


if __name__ == "__main__":
    main()
