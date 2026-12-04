"""Rows, source records, range shards and the single conflict-resolution rule.

The one rule that both the pointwise/online path and the bulk path use is
``resolve``:

    * a strictly higher business version wins;
    * otherwise the already committed row wins (first committed wins on ties).

Because the rule depends only on the committed row's version, replaying an
import record is a no-op, and an ordinary transaction racing with an import
reaches the same verdict as the import would have reached by itself.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable, List, Mapping, Optional, Sequence, Tuple

from .errors import ValidationError


def canonical_key(key: str) -> str:
    if not isinstance(key, str) or not key:
        raise ValueError("keys must be non-empty strings")
    return key


@dataclass(frozen=True)
class Record:
    """A candidate write. ``origin`` is audit metadata, never a conflict input."""

    key: str
    value: Any
    version: int
    origin: str = "txn"

    def __post_init__(self) -> None:
        canonical_key(self.key)
        if not isinstance(self.version, int):
            raise ValueError("business version must be an int")


@dataclass(frozen=True)
class Row:
    key: str
    value: Any
    version: int
    origin: str


def resolve(existing: Optional[Row], candidate: Record) -> Row:
    """Return the row that should be committed after ``candidate`` arrives.

    This is intentionally the *only* version comparison in the code base.
    """
    if existing is None:
        return Row(candidate.key, candidate.value, candidate.version, candidate.origin)
    if candidate.version > existing.version:
        return Row(candidate.key, candidate.value, candidate.version, candidate.origin)
    return existing


@dataclass(frozen=True)
class SourceShard:
    """A contiguous slice of the import source, closed/open ``[start, end)``."""

    shard_id: str
    start: str
    end: str
    records: Tuple[Record, ...] = field(default_factory=tuple)

    def __post_init__(self) -> None:
        canonical_key(self.shard_id)
        if self.start >= self.end:
            raise ValueError(f"empty or inverted range for shard {self.shard_id!r}")
        object.__setattr__(self, "records", tuple(self.records))
        for rec in self.records:
            if not (self.start <= rec.key < self.end):
                raise ValidationError(
                    f"record {rec.key!r} outside shard {self.shard_id!r} "
                    f"range [{self.start!r}, {self.end!r})"
                )

    def contains(self, key: str) -> bool:
        return self.start <= key < self.end


def partition_range(start: str, end: str, count: int) -> List[Tuple[str, str]]:
    """Split ``[start, end)`` into ``count`` lexicographic ranges by code point.

    Keys are compared as Python strings.  Ranges are returned in ascending
    order and tile the input exactly.
    """
    if count < 1:
        raise ValueError("count must be >= 1")
    if start >= end:
        raise ValueError("start must be < end")
    lo, hi = ord(start), ord(end)
    width = hi - lo
    if width < count:
        raise ValueError("not enough code points in the range for that many shards")
    # Include start/end boundaries: boundaries[0] == start, boundaries[-1] == end.
    boundaries = [chr(lo + (width * i) // count) for i in range(count + 1)]
    # Guarantee strict progress even with tiny ranges.
    for i in range(1, count + 1):
        if boundaries[i] <= boundaries[i - 1]:
            boundaries[i] = chr(ord(boundaries[i - 1]) + 1)
    boundaries[-1] = end
    return [(boundaries[i], boundaries[i + 1]) for i in range(count)]


def shard_records(shard: SourceShard) -> List[Record]:
    return list(shard.records)


def make_range_shards(
    records: Iterable[Record],
    start: str,
    end: str,
    count: int,
    *,
    prefix: str = "shard",
) -> List[SourceShard]:
    """Route ``records`` into ``count`` range shards over ``[start, end)``.

    Every key must fall inside the range.  Duplicate keys necessarily land in
    the same shard because routing is by key range; the conflict index handles
    them within that shard.
    """
    recs = list(records)
    for rec in recs:
        if not (start <= rec.key < end):
            raise ValidationError(
                f"record {rec.key!r} outside import range [{start!r}, {end!r})"
            )
    buckets: List[List[Record]] = [[] for _ in range(count)]
    ranges = partition_range(start, end, count)
    for rec in recs:
        lo, hi = ranges[-1]
        if rec.key >= hi:  # pragma: no cover - guarded above
            raise ValidationError(f"record {rec.key!r} above import range end")
        for i, (lo_i, hi_i) in enumerate(ranges):
            if lo_i <= rec.key < hi_i:
                buckets[i].append(rec)
                break
        else:  # pragma: no cover
            raise ValidationError(f"no shard owns key {rec.key!r}")
    shards = []
    for i, (lo, hi) in enumerate(ranges):
        shards.append(SourceShard(f"{prefix}-{i:02d}", lo, hi, tuple(buckets[i])))
    return shards


def conflict_key_order(entry: Mapping[str, Any]) -> Tuple[str, int, int]:
    """Sort order used when canonicalising records of one key: first by
    descending version then by ascending source position (the tie rule)."""
    return (
        entry["key"],
        -int(entry["version"]),
        int(entry["source_index"]),
    )


def canonical_batch(records: Iterable[Record]) -> List[Record]:
    """Return at most one record per key, in key order.

    Selection follows the same rule as sequential application: highest
    version, and on an equal version the earliest record in source order.
    This lets sort-then-merge write only winners while producing exactly the
    state the online path would produce.
    """
    ranked = []
    for idx, rec in enumerate(records):
        ranked.append((rec.key, -rec.version, idx, rec))
    ranked.sort(key=lambda item: (item[0], item[1], item[2]))
    winners: List[Record] = []
    last_key: Optional[str] = None
    for key, _neg, _idx, rec in ranked:
        if key != last_key:
            winners.append(rec)
            last_key = key
    return winners


def batch_conflicts(records: Sequence[Record]) -> List[dict]:
    """Describe every key that appears more than once in one source shard."""
    ranked = []
    for idx, rec in enumerate(records):
        ranked.append((rec.key, -rec.version, idx, rec))
    ranked.sort(key=lambda item: (item[0], item[1], item[2]))
    entries: List[dict] = []
    current_key: Optional[str] = None
    current: List[Tuple[int, Record]] = []

    def flush() -> None:
        nonlocal current, current_key
        if current_key is not None and len(current) > 1:
            winner_idx, winner = current[0]
            entries.append(
                {
                    "key": current_key,
                    "candidates": [
                        {
                            "source_index": idx,
                            "version": rec.version,
                            "origin": rec.origin,
                            "value_sha256": _value_sha(rec.value),
                        }
                        for idx, rec in current
                    ],
                    "winner": {
                        "source_index": winner_idx,
                        "version": winner.version,
                        "origin": winner.origin,
                        "value_sha256": _value_sha(winner.value),
                    },
                    "decision": (
                        "higher_business_version"
                        if current[1][1].version != winner.version
                        else "first_in_source_on_version_tie"
                    ),
                }
            )
        current = []

    for key, _neg, idx, rec in ranked:
        if key != current_key:
            flush()
            current_key = key
        current.append((idx, rec))
    flush()
    entries.sort(key=lambda e: e["key"])
    return entries


def _value_sha(value: Any) -> str:
    import hashlib
    import json

    blob = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(blob).hexdigest()
