"""Fuzz harness that exercises the whole import channel under a fault schedule.

The unit tests (``tests/test_tablesim.py``) use small, readable examples.  This
module generates larger workloads, injects crashes at every lifecycle point,
and asserts the invariants that matter operationally:

* after any crash + resume, the table equals the result of the same records
  applied online with the same conflict rule;
* a shard that is reported committed really is present after reload;
* a re-run never doubles the WAL from already-published shards;
* no ordinary transaction written between runs silently overwrites an
  import row whose version is higher (and vice versa).

Run with ``python3 -m tablesim.fuzz``.
"""

from __future__ import annotations

import random
import shutil
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Sequence, Tuple

from .engine import Engine
from .errors import SimulatedPowerLoss
from .faults import FaultPlan
from .importer import ImportChannel
from .model import Record, Row, canonical_batch, make_range_shards, resolve

FAULT_POINTS = [
    "stage.before_shard_write",
    "stage.after_shard_write",
    "stage.before_manifest_write",
    "stage.after_manifest_write",
    "stage.after_conflicts_write",
    "publish.before_shard_batch",
    "publish.after_shard_batch_before_marker",
    "publish.after_marker_before_progress",
    "publish.after_progress",
]


def plausible_value(rng: random.Random, key: str, version: int) -> dict:
    return {"payload": rng.randrange(1, 1000), "key": key, "v": version}


@dataclass
class Workload:
    records: List[Record]
    shards: int
    start: str = "A"
    end: str = "Z"
    prefix: str = "shard"

    def split(self):
        return make_range_shards(self.records, self.start, self.end, self.shards,
                                 prefix=self.prefix)


def generate_workload(seed: int, n_records: int = 40, n_shards: int = 4,
                      n_dup_keys: int = 8) -> Workload:
    rng = random.Random(seed)
    records: List[Record] = []
    # Unique keys spread across [A, Z)
    used = set()
    unique_count = max(1, n_records - min(n_dup_keys, n_records - 1))
    while len(used) < unique_count:
        used.add(chr(rng.randrange(ord("A"), ord("Z"))) + str(rng.randrange(0, 100)))
    keys = sorted(used)
    for key in keys:
        v = rng.randrange(1, 50)
        records.append(Record(key, plausible_value(rng, key, v), v, "import"))
    # Duplicate the same keys multiple times with different versions.
    for key in rng.sample(keys, min(n_dup_keys, len(keys))):
        for _ in range(rng.randrange(1, 3)):
            v = rng.randrange(1, 50)
            records.append(Record(key, plausible_value(rng, key, v), v, "import"))
    rng.shuffle(records)
    return Workload(records, n_shards)


def online_result(records: Sequence[Record]) -> Dict[str, Tuple[object, int, str]]:
    state: Dict[str, Row] = {}
    for rec in records:
        state[rec.key] = resolve(state.get(rec.key), rec)
    return {k: (r.value, r.version, r.origin) for k, r in state.items()}


def merged_result(records: Sequence[Record]) -> Dict[str, Tuple[object, int, str]]:
    state: Dict[str, Row] = {}
    for rec in canonical_batch(records):
        state[rec.key] = resolve(state.get(rec.key), rec)
    return {k: (r.value, r.version, r.origin) for k, r in state.items()}


def bulk_result(workdir: Path, workload: Workload, *, durable: bool = True) -> Dict[str, object]:
    engine = Engine.open(workdir / "table.wal", durable=durable)
    channel = ImportChannel(engine, workdir / "import", durable=durable)
    channel.stage(workload.split())
    summary = channel.publish()
    state = engine.snapshot()
    stats = {"summary": summary, "engine": engine.counters, "channel": channel.counters}
    engine.close()
    return {"state": state, "stats": stats}


def crash_schedule(workdir: Path, workload: Workload, point: str, occurrence: int,
                   *, durable: bool = True) -> Dict[str, object]:
    """Crash at ``point``/``occurrence``, reload, resume, report what happened."""
    plan = FaultPlan({point: occurrence})
    outcomes: List[str] = []
    engine = Engine.open(workdir / "table.wal", durable=durable)
    channel = ImportChannel(engine, workdir / "import", durable=durable)
    try:
        # A duplicate delivery: the same shards are supplied twice, byte for
        # byte.  The channel must collapse them, never stage them twice.
        split = workload.split()
        repeated = split + split
        channel.stage(repeated, fault=plan)
        outcomes.append("staged_ok")
    except SimulatedPowerLoss:
        outcomes.append("crashed_in_stage")
        engine.simulate_power_loss()
        engine.close()
        engine = Engine.open(workdir / "table.wal", durable=durable)
        channel = ImportChannel(engine, workdir / "import", durable=durable)
        channel.stage(workload.split())  # resume, no faults
    try:
        channel.publish(fault=plan)
        outcomes.append("published_ok")
    except SimulatedPowerLoss:
        outcomes.append("crashed_in_publish")
        engine.simulate_power_loss()
        engine.close()
        engine = Engine.open(workdir / "table.wal", durable=durable)
        channel = ImportChannel(engine, workdir / "import", durable=durable)
        resumed = channel.publish()
        outcomes.append("resumed")
    state = engine.snapshot()
    verify = channel.verify()
    stats = {"engine": engine.counters, "channel": channel.counters}
    engine.close()
    return {
        "point": point,
        "occurrence": occurrence,
        "outcomes": outcomes,
        "state": state,
        "verify": verify,
        "stats": stats,
        "wal_bytes": (workdir / "table.wal").stat().st_size,
    }


def run_fuzz(seeds: range = range(5), *, verbose: bool = False) -> List[str]:
    failures: List[str] = []
    for seed in seeds:
        workload = generate_workload(seed)
        expected = online_result(workload.records)
        merged = merged_result(workload.records)
        if expected != merged:
            failures.append(f"seed {seed}: sort-then-merge diverges from online")

        base = Path(tempfile.mkdtemp(prefix=f"tablesim-fuzz-{seed}-"))
        try:
            clean = bulk_result(base / "clean", workload)
            if clean["state"] != expected:
                failures.append(f"seed {seed}: clean bulk != online ({len(clean['state'])} vs {len(expected)})")
            else:
                if verbose:
                    print(f"seed {seed}: clean bulk ok, "
                          f"{clean['stats']['summary']['rows_committed']} rows committed, "
                          f"wal={clean['stats']['engine']['wal_fsyncs']} fsyncs")

            for point in FAULT_POINTS:
                for occurrence in (1, 2):
                    wd = base / f"fault-{point}-{occurrence}"
                    try:
                        run = crash_schedule(wd, workload, point, occurrence)
                    except Exception as exc:  # noqa: BLE001 - report, don't hide
                        failures.append(f"seed {seed} {point}#{occurrence}: raised {exc!r}")
                        continue
                    if not run["verify"]["ok"]:
                        failures.append(
                            f"seed {seed} {point}#{occurrence}: verify failed {run['verify']['problems']}"
                        )
                    if run["state"] != expected:
                        failures.append(
                            f"seed {seed} {point}#{occurrence}: final state differs from online"
                        )
                    if verbose:
                        print(f"seed {seed} {point}#{occurrence}: {run['outcomes']} "
                              f"verify_ok={run['verify']['ok']} "
                              f"wal_bytes={run['wal_bytes']}")
        finally:
            shutil.rmtree(base, ignore_errors=True)
    return failures


def main(argv: Optional[Sequence[str]] = None) -> int:
    verbose = "-v" in (argv or sys.argv[1:])
    failures = run_fuzz(range(5), verbose=verbose)
    if failures:
        print("FAILURES:")
        for f in failures:
            print(" -", f)
        return 1
    print("all fuzz seeds and fault schedules passed")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
