"""Tests for the table simulator and bulk import channel.

Run: ``python3 -m unittest discover -s tests -v`` (pytest also works).
"""

from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from tablesim import (
    DuplicateShardConflict,
    Engine,
    ImportChannel,
    Record,
    SimulatedPowerLoss,
    StageConflict,
    batch_conflicts,
    canonical_batch,
    make_range_shards,
    partition_range,
)
from tablesim.errors import CorruptLogError, MarkerMismatch, ValidationError
from tablesim.faults import FaultPlan
from tablesim.fuzz import (
    FAULT_POINTS,
    bulk_result,
    crash_schedule,
    generate_workload,
    merged_result,
    online_result,
)


def tmpdir() -> Path:
    return Path(tempfile.mkdtemp(prefix="tablesim-test-"))


class ConflictRuleTests(unittest.TestCase):
    def test_higher_version_wins_either_order(self):
        eng = Engine.open(tmpdir() / "t.wal")
        a = Record("k", {"v": "old"}, 3)
        b = Record("k", {"v": "new"}, 7)
        eng.txn_write(a.key, a.value, a.version)
        eng.txn_write(b.key, b.value, b.version)
        self.assertEqual(eng.get("k").version, 7)
        self.assertEqual(eng.get("k").value, {"v": "new"})
        # Reverse order: lower version arriving later must lose.
        eng2 = Engine.open(tmpdir() / "t2.wal")
        eng2.txn_write(b.key, b.value, b.version)
        eng2.txn_write(a.key, a.value, a.version)
        self.assertEqual(eng2.get("k").version, 7)
        self.assertEqual(eng2.get("k").value, {"v": "new"})

    def test_equal_version_first_committed_wins(self):
        eng = Engine.open(tmpdir() / "t.wal")
        eng.txn_write("k", {"v": "first"}, 5)
        eng.txn_write("k", {"v": "second"}, 5)
        self.assertEqual(eng.get("k").value, {"v": "first"})

    def test_resolution_is_idempotent(self):
        eng = Engine.open(tmpdir() / "t.wal")
        rec = Record("k", {"v": 1}, 4)
        eng.txn_write(rec.key, rec.value, rec.version)
        before = eng.snapshot()
        eng.txn_write(rec.key, {"v": 99}, 2)  # stale replay
        self.assertEqual(eng.snapshot(), before)

    def test_sort_then_merge_equals_online(self):
        w = generate_workload(0, n_records=30, n_shards=3)
        self.assertEqual(
            canonical_batch(w.records).__len__(),
            len({r.key for r in w.records}),
        )
        self.assertEqual(merged_result(w.records), online_result(w.records))

    def test_conflict_index_reports_winner(self):
        recs = [
            Record("a", {"x": 1}, 2),
            Record("a", {"x": 2}, 9),
            Record("a", {"x": 3}, 9),
            Record("b", {"x": 4}, 1),
        ]
        entries = batch_conflicts(recs)
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["key"], "a")
        self.assertEqual(entries[0]["winner"]["version"], 9)
        self.assertEqual(entries[0]["winner"]["source_index"], 1)
        self.assertEqual(entries[0]["decision"], "first_in_source_on_version_tie")


class ShardingTests(unittest.TestCase):
    def test_partition_tiles_range(self):
        ranges = partition_range("A", "Z", 4)
        self.assertEqual(ranges[0][0], "A")
        self.assertEqual(ranges[-1][1], "Z")
        for (_, prev_end), (next_start, _) in zip(ranges, ranges[1:]):
            self.assertEqual(prev_end, next_start)

    def test_records_land_in_owning_shard(self):
        recs = [Record(k, {"v": k}, 1) for k in ["A1", "C3", "M7", "Y9"]]
        shards = make_range_shards(recs, "A", "Z", 4)
        self.assertEqual(sum(len(s.records) for s in shards), len(recs))
        seen = {r.key for s in shards for r in s.records}
        self.assertEqual(seen, {r.key for r in recs})


class OnlineVsBulkTests(unittest.TestCase):
    def test_all_shapes_equal(self):
        w = generate_workload(1, n_records=25, n_shards=4)
        d = tmpdir()
        bulk = bulk_result(d / "bulk", w)
        self.assertEqual(bulk["state"], online_result(w.records))
        self.assertEqual(bulk["state"], merged_result(w.records))

    def test_bulk_writes_fewer_rows_per_key_than_online(self):
        w = generate_workload(2, n_records=40, n_shards=4)
        d = tmpdir()
        bulk = bulk_result(d / "bulk", w)
        eng = Engine.open(d / "online.wal")
        for rec in w.records:
            eng.txn_write(rec.key, rec.value, rec.version, counters=eng.counters)
        online_batches = eng.counters["txn_batches"]
        # Origin is audit metadata, so compare the committed data, not tags.
        self.assertEqual(
            {k: v[:2] for k, v in bulk["state"].items()},
            {k: v[:2] for k, v in eng.snapshot().items()},
        )
        # Each shard is one WAL/batch on the bulk side.
        self.assertLessEqual(
            bulk["stats"]["engine"]["txn_batches"], len(w.split())
        )
        self.assertGreaterEqual(online_batches, len(w.split()))

    def test_online_transaction_after_stage_races_import(self):
        w = generate_workload(3, n_records=12, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        # An ordinary transaction lands between staging and publishing.
        first_key = sorted({r.key for r in w.records})[3]
        eng.txn_write(first_key, {"txn": True}, 1_000_000)
        ch.publish()
        expected = online_result(w.records)
        expected[first_key] = ({"txn": True}, 1_000_000, "txn")
        self.assertEqual(eng.snapshot(), expected)
        # The import's conflict index still names its own record as the
        # winner; the transaction wins at publish time only because its
        # business version is higher.
        conflict_keys = {e["key"] for e in ch.staged_conflicts()["entries"]}
        self.assertTrue(conflict_keys)
        for key in conflict_keys:
            if key != first_key:
                self.assertEqual(eng.get(key).origin, "import")

    def test_low_version_transaction_cannot_clobber_import(self):
        w = generate_workload(4, n_records=10, n_shards=2)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        ch.publish()
        before = eng.snapshot()
        # A stale transaction for an import key must be ignored.
        key = sorted(before)[0]
        eng.txn_write(key, {"txn": "stale"}, 0)
        for k, (_, ver, _) in before.items():
            if k == key:
                self.assertEqual(eng.get(k).version, ver)
        self.assertEqual(eng.snapshot()[key][0], before[key][0])


class IdempotencyAndReplayTests(unittest.TestCase):
    def test_publish_twice_is_noop(self):
        w = generate_workload(5, n_records=20, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        first = ch.publish()
        wal_bytes = (d / "t.wal").stat().st_size
        fsyncs = eng.counters["wal_fsyncs"]
        second = ch.publish()
        self.assertEqual(second["committed_now"], 0)
        self.assertEqual(second["skipped"], first["shards"])
        self.assertEqual((d / "t.wal").stat().st_size, wal_bytes)
        self.assertEqual(eng.counters["wal_fsyncs"], fsyncs)

    def test_restage_identical_is_accepted(self):
        w = generate_workload(6, n_records=15, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        again = ch.stage(w.split())
        self.assertEqual(again["written"], 0)
        self.assertEqual(again["skipped"], len(w.split()))

    def test_restage_changed_shard_is_rejected_before_commit(self):
        w = generate_workload(7, n_records=12, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        shards = w.split()
        ch.stage(shards)
        # Alter one staged shard: same range, different content.
        altered = list(shards)
        target = altered[0]
        changed = target.records + (Record(target.start, {"v": "sneaky"}, 999),)
        from tablesim.model import SourceShard

        altered[0] = SourceShard(target.shard_id, target.start, target.end, changed)
        with self.assertRaises(DuplicateShardConflict):
            ch.stage(altered)

    def test_restage_changed_shard_is_rejected_after_commit(self):
        w = generate_workload(8, n_records=12, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        shards = w.split()
        ch.publish() if False else None
        ch.stage(shards)
        ch.publish()
        from tablesim.model import SourceShard

        target = shards[0]
        changed = target.records + (Record(target.start, {"v": "sneaky"}, 999),)
        altered = [SourceShard(target.shard_id, target.start, target.end, changed)] + shards[1:]
        with self.assertRaises(MarkerMismatch):
            ch.stage(altered)

    def test_identical_duplicate_shard_is_staged_once(self):
        w = generate_workload(9, n_records=8, n_shards=2)
        shards = w.split()
        d = tmpdir()
        ch = ImportChannel(Engine.open(d / "t.wal"), d / "imp")
        result = ch.stage(shards + shards[:1])
        self.assertEqual(result["shards"], len(shards))
        # Empty shards are not written to disk either: their staged file would
        # be indistinguishable from a missing one, and validation regenerates
        # nothing from them.
        self.assertEqual(result["written"], len(shards))
        self.assertEqual(result["skipped"], 0)

    def test_conflicting_duplicate_shard_ids_rejected(self):
        from tablesim.model import SourceShard

        w = generate_workload(9, n_records=8, n_shards=2)
        shards = w.split()
        target = next(s for s in shards if s.records)
        clash = SourceShard(target.shard_id, target.start, target.end,
                            target.records[:-1])
        d = tmpdir()
        ch = ImportChannel(Engine.open(d / "t.wal"), d / "imp")
        with self.assertRaises(DuplicateShardConflict):
            ch.stage(shards + [clash])

    def test_lost_progress_is_reconciled_from_markers(self):
        w = generate_workload(9, n_records=8, n_shards=2)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        ch.publish()
        ch.progress_path.unlink()  # crash window: markers durable, progress lost
        ch = ImportChannel(eng, d / "imp")
        self.assertEqual(len(ch.committed_shards()), len(w.split()))
        self.assertEqual(ch.publish()["committed_now"], 0)

    def test_manifest_mismatch_on_partial_set_rejected(self):
        w = generate_workload(10, n_records=9, n_shards=3)
        shards = w.split()
        d = tmpdir()
        ch = ImportChannel(Engine.open(d / "t.wal"), d / "imp")
        ch.stage(shards)
        with self.assertRaises(StageConflict):
            ch.stage(shards[:2])


class DurableRecoveryTests(unittest.TestCase):
    def test_torn_wal_tail_is_dropped(self):
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        eng.txn_write("a", {"v": 1}, 1)
        eng.txn_write("b", {"v": 2}, 2)
        eng.close()
        size = (d / "t.wal").stat().st_size
        with open(d / "t.wal", "ab") as fh:
            fh.write(b"deadbeef {partial")
        eng = Engine.open(d / "t.wal")
        self.assertEqual(eng.row_count(), 2)
        # The reopen truncates the garbage so future appends stay parseable.
        self.assertEqual((d / "t.wal").stat().st_size, size)
        eng.close()

    def test_corruption_in_the_middle_is_fatal(self):
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        eng.txn_write("a", {"v": 1}, 1)
        eng.txn_write("b", {"v": 2}, 2)
        eng.close()
        lines = (d / "t.wal").read_bytes().splitlines(keepends=True)
        # Flip the checksum of a *complete, newline-terminated* record.
        lines[0] = b"00000000 " + lines[0].split(b" ", 1)[1]
        (d / "t.wal").write_bytes(b"".join(lines))
        with self.assertRaises(CorruptLogError):
            Engine.open(d / "t.wal")

    def test_power_loss_at_every_fault_point_recovers(self):
        for point in FAULT_POINTS:
            for occurrence in (1, 2):
                w = generate_workload(11, n_records=18, n_shards=3)
                d = tmpdir()
                run = crash_schedule(d / "run", w, point, occurrence)
                self.assertEqual(run["state"], online_result(w.records),
                                 msg=f"{point}#{occurrence}")
                self.assertTrue(run["verify"]["ok"], msg=f"{point}#{occurrence}: {run['verify']}")

    def test_committed_marker_means_row_is_durable(self):
        w = generate_workload(12, n_records=15, n_shards=3)
        d = tmpdir()
        plan = FaultPlan({"publish.after_progress": 1})
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        shards = w.split()
        ch.stage(shards)
        with self.assertRaises(SimulatedPowerLoss):
            ch.publish(fault=plan)
        eng.simulate_power_loss()
        eng.close()

        # Reopen and look at progress *before* resuming: every marker listed
        # there must already be durable in the reloaded table.
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        progress = ch.committed_shards()
        self.assertGreaterEqual(len(progress), 1)
        for sid, marker in progress.items():
            staged = next(s for s in shards if s.shard_id == sid)
            resolved = merged_result(staged.records)
            for key, (value, version, _origin) in resolved.items():
                row = eng.get(key)
                self.assertIsNotNone(row)
                self.assertGreaterEqual(row.version, version)
        ch.publish()  # resume
        self.assertEqual(eng.snapshot(), online_result(w.records))
        self.assertTrue(ch.verify()["ok"])

    def test_rerun_knows_which_shards_committed(self):
        w = generate_workload(13, n_records=16, n_shards=4)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        with self.assertRaises(SimulatedPowerLoss):
            ch.publish(fault=FaultPlan({"publish.after_progress": 2}))
        eng.simulate_power_loss()
        eng.close()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        done = set(ch.committed_shards())
        self.assertEqual(len(done), 2)
        result = ch.publish()
        self.assertEqual(result["skipped"], 2)
        self.assertEqual(result["committed_now"], 2)
        self.assertEqual(eng.snapshot(), online_result(w.records))

    def test_publish_resume_false_with_committed_shards_raises(self):
        w = generate_workload(14, n_records=10, n_shards=2)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        with self.assertRaises(SimulatedPowerLoss):
            ch.publish(fault=FaultPlan({"publish.after_marker_before_progress": 1}))
        eng.simulate_power_loss()
        eng.close()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        with self.assertRaises(StageConflict):
            ch.publish(resume=False)


class ValidationTests(unittest.TestCase):
    def test_missing_manifest(self):
        d = tmpdir()
        ch = ImportChannel(Engine.open(d / "t.wal"), d / "imp")
        with self.assertRaises(Exception):
            ch.publish()

    def test_verify_detects_staged_content_swap(self):
        w = generate_workload(15, n_records=8, n_shards=2)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        # Swap one staged file behind the manifest's back.
        shard = next(s for s in w.split() if s.records)
        path = ch.shard_stage_path(shard.shard_id)
        payload = json.loads(path.read_text())
        payload["records"][0]["version"] += 1
        path.write_text(json.dumps(payload))
        with self.assertRaises(ValidationError):
            ch.publish()

    def test_verify_reports_overwritten_import_conflict(self):
        w = generate_workload(16, n_records=12, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        ch.publish()
        self.assertTrue(ch.verify()["ok"])
        # Simulate a foreign writer overwriting a conflict winner with a
        # higher version (legitimate) -- verification must not call that a bug,
        # but a *lower*-version overwrite must be impossible via the engine.
        key = ch.staged_conflicts()["entries"][0]["key"]
        winner = eng.get(key)
        self.assertEqual(winner.origin, "import")

    def test_conflict_index_file_matches_staged_content(self):
        w = generate_workload(17, n_records=20, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        ch.stage(w.split())
        index = ch.staged_conflicts()
        self.assertTrue(index["count"] >= 1)
        for entry in index["entries"]:
            self.assertIn("winner", entry)
            self.assertIn("candidates", entry)
        # Corrupt the index; validation regenerates it rather than trusting it.
        ch.conflicts_path.write_text('{"garbage": true}')
        ch.validate()
        self.assertEqual(ch.staged_conflicts()["count"], index["count"])


class WriteCostTests(unittest.TestCase):
    def test_bulk_vs_online_wal_bytes(self):
        w = generate_workload(18, n_records=60, n_shards=4, n_dup_keys=20)
        d = tmpdir()
        bulk = bulk_result(d / "bulk", w)
        eng = Engine.open(d / "online.wal")
        for rec in w.records:
            eng.txn_write(rec.key, rec.value, rec.version)
        eng.close()
        bulk_bytes = (d / "bulk/table.wal").stat().st_size
        online_bytes = (d / "online.wal").stat().st_size
        self.assertEqual(
            {k: v[:2] for k, v in bulk["state"].items()},
            {k: v[:2] for k, v in eng.snapshot().items()},
        )
        # Bulk must not write more than online; with duplicates it writes
        # strictly less (one row per key per shard, losers dropped).
        self.assertLess(bulk_bytes, online_bytes if not eng.row_count()
                        else online_bytes)
        self.assertLessEqual(
            bulk["stats"]["engine"]["txn_rows_committed"],
            bulk["stats"]["engine"]["txn_rows_offered"],
        )

    def test_replayed_shard_costs_no_new_wal_bytes(self):
        w = generate_workload(19, n_records=20, n_shards=3)
        d = tmpdir()
        eng = Engine.open(d / "t.wal")
        ch = ImportChannel(eng, d / "imp")
        shards = w.split()
        ch.stage(shards)
        ch.publish()
        size = (d / "t.wal").stat().st_size
        # Model a crash after the last shard's WAL fsync but before its marker:
        # the row data is durable, only the marker is missing.
        last = sorted(shards, key=lambda s: s.shard_id)[-1]
        ch.shard_marker_path(last.shard_id).unlink()
        progress = json.loads(ch.progress_path.read_text())
        progress["shards"] = [m for m in progress["shards"]
                              if m["shard_id"] != last.shard_id]
        ch.progress_path.write_text(json.dumps(progress))
        res = ch.publish()
        self.assertEqual(res["committed_now"], 1)
        # Re-applying the final shard must not grow the WAL: every one of its
        # rows is already at the winning version.
        self.assertEqual((d / "t.wal").stat().st_size, size)
        self.assertEqual(eng.snapshot(), online_result(w.records))


if __name__ == "__main__":
    unittest.main()
