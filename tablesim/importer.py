"""Bulk import channel: range-sharded staging, conflict index, publication.

Protocol
--------
1. ``ImportChannel.stage(shards)`` writes a manifest + one staged file per
   shard, deriving the cross-shard conflict index from the staged content.
   Staging is resumable: a second ``stage`` resumes a process that died after
   validation but before any shard committed.  A repeated shard is accepted
   only if its content hash is identical; otherwise it raises
   ``DuplicateShardConflict``.  A shard that has already *committed* cannot be
   changed by a resume, so an altered duplicate is rejected outright.
2. ``publish()`` validates every staged shard against the manifest and against
   the live table, then commits **one shard per WAL batch**, fsyncing after
   each.  After each fsync it atomically advances ``progress.json`` with the
   shard id and the exact WAL byte offset.  A crash can therefore lose at most
   the in-flight shard, and a re-run reads ``commit_markers`` to know exactly
   which shards are durable.  The in-flight shard is safe to reapply because
   :func:`resolve` is idempotent for already committed records.
3. ``verify()`` compares every committed shard's marker against the live
   table and reports rows whose current value came from another origin.
"""

from __future__ import annotations

import json
import threading
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Sequence

from .engine import Engine
from .errors import (
    DuplicateShardConflict,
    MarkerMismatch,
    MissingManifest,
    StageConflict,
    ValidationError,
)
from .faults import NoFaults
from .fsutil import atomic_write, read_json, sha256_json
from .model import Record, Row, SourceShard, batch_conflicts, canonical_batch

FORMAT_VERSION = 1


def _manifest_payload(shards: Sequence[SourceShard], *, source: str) -> Dict[str, Any]:
    return {
        "format": FORMAT_VERSION,
        "source": source,
        "shards": [
            {
                "shard_id": s.shard_id,
                "start": s.start,
                "end": s.end,
                "records": len(s.records),
                # Pin the exact staged bytes.  A change to any record, even a
                # losing one, is a different import and must be re-staged
                # deliberately rather than silently republished.
                "sha256": sha256_json(_shard_payload(s)),
            }
            for s in shards
        ],
        "canonical_batch": [
            {"key": r.key, "version": r.version, "value": r.value, "origin": r.origin}
            for r in canonical_batch(
                rec for s in shards for rec in s.records
            )
        ],
    }


def _shard_payload(shard: SourceShard) -> Dict[str, Any]:
    return {
        "shard_id": shard.shard_id,
        "start": shard.start,
        "end": shard.end,
        "records": [
            {"key": r.key, "value": r.value, "version": r.version, "origin": r.origin}
            for r in shard.records
        ],
    }


def _records_from(payload: Dict[str, Any]) -> List[Record]:
    return [
        Record(r["key"], r["value"], int(r["version"]), r.get("origin", "import"))
        for r in payload["records"]
    ]


class ImportChannel:
    def __init__(self, engine: Engine, directory, *, source: str = "bulk",
                 durable: bool = True) -> None:
        self.engine = engine
        self.dir = Path(directory)
        self.source = source
        self.durable = durable
        self.manifest_path = self.dir / "manifest.json"
        self.conflicts_path = self.dir / "conflicts.json"
        self.progress_path = self.dir / "progress.json"
        self.shards_dir = self.dir / "shards"
        self._lock = threading.Lock()
        self.counters: Dict[str, int] = {
            "stage_runs": 0,
            "stage_shards_written": 0,
            "stage_shards_skipped": 0,
            "publish_shards_committed": 0,
            "publish_shards_skipped": 0,
            "publish_shards_reapplied": 0,
            "publish_records_offered": 0,
            "publish_rows_committed": 0,
            "publish_rows_unchanged": 0,
            "publish_fsyncs": 0,
            "validation_checks": 0,
        }

    # -- paths --------------------------------------------------------------
    def shard_stage_path(self, shard_id: str) -> Path:
        return self.shards_dir / f"{shard_id}.json"

    def shard_marker_path(self, shard_id: str) -> Path:
        return self.shards_dir / f"{shard_id}.committed.json"

    def _progress(self) -> Dict[str, Any]:
        if self.progress_path.exists():
            progress = read_json(self.progress_path)
        else:
            progress = {"format": FORMAT_VERSION, "source": self.source, "shards": []}
        known = {s["shard_id"] for s in progress["shards"]}
        # Adopt any marker written after a WAL fsync but whose progress update
        # was lost.  The marker is only written once the shard batch is durable,
        # so adopting it can never skip an uncommitted shard.
        if self.shards_dir.exists():
            for marker_path in sorted(self.shards_dir.glob("*.committed.json")):
                marker = read_json(marker_path)
                sid = marker.get("shard_id")
                if sid and sid not in known:
                    progress["shards"].append(marker)
                    known.add(sid)
        progress["shards"].sort(key=lambda m: (m.get("wal_seq", 0), m["shard_id"]))
        return progress

    def _write_progress(self, progress: Dict[str, Any]) -> None:
        atomic_write(self.progress_path, json.dumps(progress, sort_keys=True).encode(),
                     durable=self.durable)

    # -- staging ------------------------------------------------------------
    def stage(self, shards: Iterable[SourceShard], *, fault=None, resume: bool = True) -> Dict[str, Any]:
        fault = fault or NoFaults()
        shards_list = _dedupe_shards(list(shards))
        with self._lock:
            self.dir.mkdir(parents=True, exist_ok=True)
            self.shards_dir.mkdir(parents=True, exist_ok=True)
            progress = self._progress()
            committed_ids = {s["shard_id"] for s in progress["shards"]}

            staged_manifest: Optional[Dict[str, Any]] = None
            if self.manifest_path.exists():
                if not resume:
                    raise StageConflict("manifest already exists; resume=False")
                staged_manifest = read_json(self.manifest_path)
                self._check_manifest_compatible(staged_manifest, shards_list, committed_ids)

            wanted = {s.shard_id: s for s in shards_list}
            self.counters["stage_runs"] += 1
            written = 0
            skipped = 0
            # Stage each shard.  Files are written atomically and are only
            # announced once durable.  Shards already committed are not
            # rewritten at all: their content is immutable in this run.
            for shard in shards_list:
                if shard.shard_id in committed_ids:
                    sk = self._existing_stage(shard)
                    if not sk["ok"]:
                        raise MarkerMismatch(
                            f"shard {shard.shard_id!r} is already committed with "
                            f"different content; refusing to re-stage"
                        )
                    skipped += 1
                    self.counters["stage_shards_skipped"] += 1
                    continue
                path = self.shard_stage_path(shard.shard_id)
                payload = _shard_payload(shard)
                if path.exists():
                    existing = read_json(path)
                    if sha256_json(existing) == sha256_json(payload):
                        skipped += 1
                        self.counters["stage_shards_skipped"] += 1
                        continue
                    raise DuplicateShardConflict(
                        f"shard {shard.shard_id!r} was staged with different content"
                    )
                fault.check("stage.before_shard_write", shard.shard_id)
                atomic_write(path, json.dumps(payload, sort_keys=True).encode(),
                             durable=self.durable)
                written += 1
                self.counters["stage_shards_written"] += 1
                fault.check("stage.after_shard_write", shard.shard_id)

            # Manifest is derived from staged shards *and* this run's shards.
            all_shards = [_load_staged(self, sid) for sid in sorted(wanted)]
            manifest = _manifest_payload(all_shards, source=self.source)
            fault.check("stage.before_manifest_write", None)
            atomic_write(self.manifest_path, json.dumps(manifest, sort_keys=True).encode(),
                         durable=self.durable)
            fault.check("stage.after_manifest_write", None)

            # Conflict index: derived from the staged content, canonical order.
            index = _build_conflict_index(all_shards)
            atomic_write(self.conflicts_path, json.dumps(index, sort_keys=True).encode(),
                         durable=self.durable)
            fault.check("stage.after_conflicts_write", None)
            return {
                "written": written,
                "skipped": skipped,
                "shards": len(shards_list),
                "conflicts": index["count"],
            }

    def _check_manifest_compatible(self, manifest, shards_list, committed_ids) -> None:
        if manifest.get("format") != FORMAT_VERSION:
            raise StageConflict("manifest format version mismatch")
        if manifest.get("source") != self.source:
            raise StageConflict("manifest belongs to a different import source")
        listed = {s["shard_id"] for s in manifest["shards"]}
        incoming = {s.shard_id for s in shards_list}
        if listed != incoming:
            missing = listed - incoming
            extra = incoming - listed
            raise StageConflict(
                f"resume must supply exactly the staged shard set; "
                f"missing={sorted(missing)} extra={sorted(extra)}"
            )

    def _existing_stage(self, shard: SourceShard) -> Dict[str, Any]:
        path = self.shard_stage_path(shard.shard_id)
        if not path.exists():
            return {"ok": False}
        return {"ok": sha256_json(read_json(path)) == sha256_json(_shard_payload(shard))}

    def staged_manifest(self) -> Dict[str, Any]:
        if not self.manifest_path.exists():
            raise MissingManifest("no staged manifest")
        return read_json(self.manifest_path)

    def staged_conflicts(self) -> Dict[str, Any]:
        if not self.conflicts_path.exists():
            return {"format": FORMAT_VERSION, "entries": [], "count": 0}
        return read_json(self.conflicts_path)

    # -- validation ---------------------------------------------------------
    def validate(self, *, fault=None) -> Dict[str, Any]:
        fault = fault or NoFaults()
        manifest = self.staged_manifest()
        if manifest.get("source") != self.source:
            raise ValidationError("manifest source does not match channel")
        if manifest.get("format") != FORMAT_VERSION:
            raise ValidationError("manifest format version mismatch")
        self.counters["validation_checks"] += 1
        staged: List[SourceShard] = []
        for entry in manifest["shards"]:
            payload = read_json(self.shard_stage_path(entry["shard_id"]))
            if payload["shard_id"] != entry["shard_id"]:
                raise ValidationError(f"staged shard id mismatch for {entry['shard_id']}")
            if (payload["start"], payload["end"]) != (entry["start"], entry["end"]):
                raise ValidationError(f"staged range mismatch for {entry['shard_id']}")
            if len(payload["records"]) != entry["records"]:
                raise ValidationError(f"staged record count mismatch for {entry['shard_id']}")
            if sha256_json(payload) != entry.get("sha256"):
                raise ValidationError(
                    f"staged shard {entry['shard_id']} content changed since staging"
                )
            shard = SourceShard(
                entry["shard_id"], entry["start"], entry["end"],
                tuple(_records_from(payload)),
            )
            staged.append(shard)
        # Tiling check: shards must not overlap and must cover one range.
        ordered = sorted(staged, key=lambda s: s.start)
        for prev, nxt in zip(ordered, ordered[1:]):
            if prev.end > nxt.start:
                raise ValidationError(
                    f"shards {prev.shard_id!r} and {nxt.shard_id!r} overlap"
                )
            if prev.end < nxt.start:
                raise ValidationError(
                    f"gap between shards {prev.shard_id!r} and {nxt.shard_id!r}"
                )
        # The manifest's canonical batch must equal what the staged files imply.
        expected = _manifest_payload(staged, source=self.source)
        if sha256_json(expected) != sha256_json(manifest):
            raise ValidationError("manifest does not match staged shard contents")
        # The conflict index must equal what the staged files imply.  If it is
        # missing (crash after manifest write) or stale, regenerate it.
        index = _build_conflict_index(staged)
        if not self.conflicts_path.exists() or sha256_json(self.staged_conflicts()) != sha256_json(index):
            atomic_write(self.conflicts_path, json.dumps(index, sort_keys=True).encode(),
                         durable=self.durable)
        return {
            "shards": len(staged),
            "records": sum(len(s.records) for s in staged),
            "conflicts": index["count"],
            "canonical_rows": len(manifest["canonical_batch"]),
        }

    # -- publication --------------------------------------------------------
    def publish(self, *, fault=None, resume: bool = True) -> Dict[str, Any]:
        fault = fault or NoFaults()
        with self._lock:
            if not self.manifest_path.exists():
                raise MissingManifest("stage() must run before publish()")
            manifest = self.staged_manifest()
            validated = self.validate(fault=fault)
            progress = self._progress()
            done_ids = {s["shard_id"] for s in progress["shards"]}
            if not resume:
                try:
                    verify = self.verify()
                except Exception:
                    verify = {"ok": False}
                if done_ids or verify.get("problems"):
                    raise StageConflict(
                        "publish(resume=False) but shards are already committed "
                        "or the publication is unverified: " + ", ".join(sorted(done_ids))
                    )
            # WAL sequence numbers must be strictly increasing across the
            # entire log, including transactions that ran before this publish
            # and shards committed by an earlier interrupted run.
            base_seq = self.engine.wal.last_seq
            committed_now = 0
            skipped = 0
            reapplied = 0
            offered = 0
            rows_committed = 0
            rows_unchanged = 0
            for entry in manifest["shards"]:
                sid = entry["shard_id"]
                if sid in done_ids:
                    skipped += 1
                    self.counters["publish_shards_skipped"] += 1
                    offered += len(_records_from(read_json(self.shard_stage_path(sid))))
                    continue
                payload = read_json(self.shard_stage_path(sid))
                records = _records_from(payload)
                offered += len(records)
                # A crash can land after this shard's WAL fsync but before its
                # marker.  Its rows are then already durable while the shard
                # still looks uncommitted; re-applying it is safe (resolve is
                # idempotent) and costs no WAL bytes because nothing changes.
                if _looks_applied(self.engine, records):
                    reapplied += 1
                fault.check("publish.before_shard_batch", sid)
                seq = base_seq + manifest_seq(manifest, sid)
                counters = {
                    "txn_batches": 0,
                    "txn_rows_offered": 0,
                    "txn_rows_committed": 0,
                    "txn_rows_unchanged": 0,
                    "wal_fsyncs": self.engine.counters["wal_fsyncs"],
                }
                result = self.engine.apply_batch(
                    records, origin_default="import", fault=fault, seq=seq,
                    counters=counters,
                )
                rows_committed += result["committed"]
                rows_unchanged += result["unchanged"]
                self.counters["publish_records_offered"] += len(records)
                self.counters["publish_rows_committed"] += result["committed"]
                self.counters["publish_rows_unchanged"] += result["unchanged"]
                self.counters["publish_fsyncs"] = self.engine.wal.fsyncs
                fault.check("publish.after_shard_batch_before_marker", sid)
                marker = {
                    "format": FORMAT_VERSION,
                    "shard_id": sid,
                    "stage_sha256": sha256_json(payload),
                    "wal_offset": self.engine.wal.durable_size,
                    "wal_seq": seq,
                    "rows_committed": result["committed"],
                }
                atomic_write(self.shard_marker_path(sid),
                             json.dumps(marker, sort_keys=True).encode(),
                             durable=self.durable)
                fault.check("publish.after_marker_before_progress", sid)
                progress["shards"].append(marker)
                self._write_progress(progress)
                committed_now += 1
                self.counters["publish_shards_committed"] += 1
                fault.check("publish.after_progress", sid)
            return {
                "done": True,
                "shards": len(manifest["shards"]),
                "committed_now": committed_now,
                "skipped": skipped,
                "reapplied": reapplied,
                "records_offered": offered,
                "rows_committed": rows_committed,
                "rows_unchanged": rows_unchanged,
                "validated": validated,
            }

    def committed_shards(self) -> Dict[str, Dict[str, Any]]:
        return {s["shard_id"]: s for s in self._progress()["shards"]}

    # -- verification -------------------------------------------------------
    def verify(self) -> Dict[str, Any]:
        manifest = self.staged_manifest()
        progress = self._progress()
        markers = {s["shard_id"]: s for s in progress["shards"]}
        problems: List[Dict[str, Any]] = []
        for entry in manifest["shards"]:
            payload = read_json(self.shard_stage_path(entry["shard_id"]))
            if not entry["shard_id"] in markers:
                problems.append({"kind": "uncommitted", "shard": entry["shard_id"]})
                continue
            marker = markers[entry["shard_id"]]
            if marker.get("stage_sha256") != sha256_json(payload):
                problems.append({"kind": "stage_changed", "shard": entry["shard_id"]})
            if self.engine.wal.durable_size < int(marker.get("wal_offset", 0)):
                problems.append({"kind": "wal_behind", "shard": entry["shard_id"]})
        for conflict in _build_conflict_index(
            [SourceShard(e["shard_id"], e["start"], e["end"],
                         tuple(_records_from(read_json(self.shard_stage_path(e["shard_id"])))))
             for e in manifest["shards"]]
        )["entries"]:
            row = self.engine.get(conflict["key"])
            if row is None:
                problems.append({"kind": "missing_conflict_winner", "key": conflict["key"]})
            elif row.version < conflict["winner"]["version"]:
                problems.append({"kind": "conflict_winner_lost", "key": conflict["key"]})
        return {
            "ok": not problems,
            "problems": problems,
            "committed_shards": len(markers),
            "staged_shards": len(manifest["shards"]),
            "rows": self.engine.row_count(),
        }


def manifest_seq(manifest: Dict[str, Any], shard_id: str) -> int:
    """One deterministic WAL sequence number per shard, derived from its order."""
    for i, entry in enumerate(manifest["shards"], start=1):
        if entry["shard_id"] == shard_id:
            return i
    raise KeyError(shard_id)


def _load_staged(channel: ImportChannel, shard_id: str) -> SourceShard:
    payload = read_json(channel.shard_stage_path(shard_id))
    return SourceShard(
        payload["shard_id"], payload["start"], payload["end"],
        tuple(_records_from(payload)),
    )


def _dedupe_shards(shards: Sequence[SourceShard]) -> List[SourceShard]:
    """Collapse repeated shard ids.

    A repeated id with byte-identical content is the same shard delivered
    twice (a retried upload); it is staged once.  A repeated id with different
    content is ambiguous and is rejected.
    """
    seen: Dict[str, str] = {}
    kept: List[SourceShard] = []
    for shard in shards:
        digest = sha256_json(_shard_payload(shard))
        if shard.shard_id in seen:
            if seen[shard.shard_id] != digest:
                raise DuplicateShardConflict(
                    f"shard {shard.shard_id!r} supplied twice with different content"
                )
            continue
        seen[shard.shard_id] = digest
        kept.append(shard)
    return kept


def _validate_shard_set(shards: Sequence[SourceShard]) -> None:
    ids = [s.shard_id for s in shards]
    if len(set(ids)) != len(ids):
        raise DuplicateShardConflict("the same shard id appears twice in one stage call")
    ordered = sorted(shards, key=lambda s: s.start)
    for prev, nxt in zip(ordered, ordered[1:]):
        if prev.end > nxt.start:
            raise ValidationError(
                f"shards {prev.shard_id!r} and {nxt.shard_id!r} overlap"
            )
        if prev.end < nxt.start:
            raise ValidationError(
                f"gap between shards {prev.shard_id!r} and {nxt.shard_id!r}"
            )


def _build_conflict_index(shards: Sequence[SourceShard]) -> Dict[str, Any]:
    source: List[Record] = []
    for idx, shard in enumerate(sorted(shards, key=lambda s: s.start)):
        for rec in shard.records:
            source.append(rec)
    entries = batch_conflicts(source)
    # A key owned by two shards would be a cross-shard clash; range tiling
    # makes that impossible, but record each key's owner so verification and
    # the operator can see which shard supplies a winner.
    positions: Dict[str, List[str]] = {}
    for shard in shards:
        for rec in shard.records:
            positions.setdefault(rec.key, []).append(shard.shard_id)
    for e in entries:
        e["shards"] = sorted(set(positions.get(e["key"], [])))
    return {
        "format": FORMAT_VERSION,
        "entries": entries,
        "count": len(entries),
        "keys_with_multiple_shards": sum(
            1 for k, v in positions.items() if len(v) > 1
        ),
    }


def _looks_applied(engine: Engine, records: Sequence[Record]) -> bool:
    """True when at least one staged record is already reflected in the table."""
    for rec in records:
        row = engine.get(rec.key)
        if row is not None and row.version >= rec.version and row.origin == "import":
            return True
    return False
