"""The table engine: a single-writer, WAL-backed map with a real transaction path.

Ordinary transactions and the bulk import channel both commit through the same
``apply_batch`` method, which applies :func:`tablesim.model.resolve` to every
candidate.  The bulk channel is therefore not a private back door: it is a
staging + publish protocol in front of the same resolution rule.
"""

from __future__ import annotations

import threading
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from .faults import NoFaults
from .model import Record, Row, resolve
from .wal import Wal


class Engine:
    def __init__(self, wal: Wal) -> None:
        self.wal = wal
        self._lock = threading.Lock()
        self._open = True
        self._txn_seq = wal.last_seq
        # Counters for write-cost accounting.  ``wal_fsyncs`` includes the
        # fsync that creates a brand-new WAL file.
        self.counters: Dict[str, int] = {
            "txn_batches": 0,
            "txn_rows_offered": 0,
            "txn_rows_committed": 0,
            "txn_rows_unchanged": 0,
            "wal_fsyncs": 0,
        }
        self.counters["wal_fsyncs"] = wal.fsyncs

    # -- construction -------------------------------------------------------
    @classmethod
    def open(cls, path, *, durable: bool = True, fault=None) -> "Engine":
        wal = Wal(Path(path), durable=durable)
        return cls(wal)

    def close(self) -> None:
        with self._lock:
            self.wal.close()
            self._open = False

    def reopen(self) -> "Engine":
        self.close()
        return Engine(Wal(self.wal.path, durable=self.wal.durable))

    def simulate_power_loss(self) -> int:
        """Discard bytes past the last fsync on the real file."""
        with self._lock:
            lost = self.wal.simulate_power_loss()
            self.wal.close()
            self._open = False
        return lost

    # -- state --------------------------------------------------------------
    @property
    def rows(self) -> Dict[str, Row]:
        return dict(self.wal.rows)

    def get(self, key: str) -> Optional[Row]:
        return self.wal.rows.get(key)

    def row_count(self) -> int:
        return len(self.wal.rows)

    def snapshot(self) -> Dict[str, Tuple[object, int, str]]:
        return {
            k: (row.value, row.version, row.origin) for k, row in self.wal.rows.items()
        }

    # -- shared commit path -------------------------------------------------
    def apply_batch(self, records: Sequence[Record], *, origin_default: str = "txn",
                    fault=None, seq: Optional[int] = None, counters: Optional[Dict[str, int]] = None, force: bool = False) -> Dict[str, object]:
        """Resolve and commit ``records`` in one atomic WAL batch."""
        fault = fault or NoFaults()
        adm = counters if counters is not None else self.counters
        fault.check("commit.before_lock", None)
        with self._lock:
            if not self._open:
                raise RuntimeError("engine is closed")
            puts: List[Dict[str, object]] = []
            offered = 0
            committed = 0
            unchanged = 0
            # Resolve against a batch-local working set so that two records for
            # the same key inside one batch are ordered by business version,
            # exactly as sequential online writes would be.  A record that
            # changes nothing *relative to this batch's working set* is
            # dropped before the WAL write, which is what makes a re-applied
            # shard cheap: the already committed rows are never re-offered.
            working: Dict[str, Row] = {}
            for rec in records:
                offered += 1
                current = working.get(rec.key)
                if current is None:
                    current = self.wal.rows.get(rec.key)
                chosen = resolve(current, rec)
                if current is not None and chosen is current:
                    unchanged += 1
                    continue
                if rec.key not in working and chosen == self.wal.rows.get(rec.key):
                    unchanged += 1
                    continue
                working[rec.key] = chosen
                puts.append(_row_payload(chosen))
                committed += 1
            self._txn_seq += 1
            if seq is None:
                seq = self._txn_seq
            else:
                self._txn_seq = max(self._txn_seq, int(seq))
            payload = {"t": "batch", "seq": int(seq), "puts": puts}
            # Always keep the engine's own ledger current; a caller-supplied
            # dict (the import channel) gets a parallel view of the same data.
            for ledger in (self.counters, adm):
                ledger["txn_batches"] = ledger.get("txn_batches", 0) + 1
                ledger["txn_rows_offered"] = ledger.get("txn_rows_offered", 0) + offered
                ledger["txn_rows_committed"] = ledger.get("txn_rows_committed", 0) + committed
                ledger["txn_rows_unchanged"] = ledger.get("txn_rows_unchanged", 0) + unchanged
            if not puts and not force:
                # Import replay of a fully committed shard: nothing to write.
                for ledger in (self.counters, adm):
                    ledger["batches_elided"] = ledger.get("batches_elided", 0) + 1
                return {"puts": 0, "offered": offered, "committed": 0,
                        "unchanged": unchanged, "seq": int(seq), "elided": True}
            # The WAL is append-only; even a transaction batch that changes
            # nothing is fsynced, because commit is the durability unit.
            self.wal.append(payload, fault=fault)
            for ledger in (self.counters, adm):
                ledger["wal_fsyncs"] = self.wal.fsyncs
            for put in puts:
                row = Row(put["key"], put["value"], int(put["version"]),
                          str(put.get("origin", origin_default)))
                self.wal.rows[row.key] = row
            return {
                "puts": len(puts),
                "offered": offered,
                "committed": committed,
                "unchanged": unchanged,
                "seq": int(seq),
            }

    # -- online / pointwise API --------------------------------------------
    def txn_write(self, key: str, value, version: int, *, fault=None,
                  counters: Optional[Dict[str, int]] = None) -> Dict[str, object]:
        return self.apply_batch(
            [Record(key, value, version, origin="txn")], fault=fault,
            counters=counters, force=True,
        )

    def txn_write_many(self, records: Iterable[Record], *, fault=None,
                       counters: Optional[Dict[str, int]] = None) -> Dict[str, object]:
        return self.apply_batch(list(records), fault=fault, counters=counters,
                                force=True)


def _row_payload(row: Row) -> Dict[str, object]:
    return {
        "key": row.key,
        "value": row.value,
        "version": row.version,
        "origin": row.origin,
    }
