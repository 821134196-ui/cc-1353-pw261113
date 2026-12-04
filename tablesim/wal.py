"""Append-only write-ahead log with per-line checksums and torn-tail recovery.

Each logical batch (a transaction, or one import step) is exactly one WAL
line, so a batch is atomic with respect to power loss.  The line is only
considered committed after ``fsync``; ``durable_size`` tracks that boundary
and is used by the power-loss simulation to discard bytes that never reached
stable storage.
"""

from __future__ import annotations

import json
import os
import zlib
from pathlib import Path
from typing import Any, Dict, List, Optional

from .errors import CorruptLogError
from .fsutil import fsync_dir
from .model import Row


def _encode_line(payload: Dict[str, Any]) -> bytes:
    blob = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
    crc = zlib.crc32(blob) & 0xFFFFFFFF
    return f"{crc:08x} ".encode() + blob + b"\n"


def _decode_line(raw: bytes) -> Optional[Dict[str, Any]]:
    if not raw.endswith(b"\n"):
        return None
    crc_text, _, blob = raw[:-1].partition(b" ")
    if len(crc_text) != 8 or not blob:
        return None
    try:
        crc = int(crc_text, 16)
    except ValueError:
        return None
    if crc != (zlib.crc32(blob) & 0xFFFFFFFF):
        return None
    try:
        obj = json.loads(blob)
    except json.JSONDecodeError:
        return None
    if not isinstance(obj, dict):
        return None
    return obj


class Wal:
    def __init__(self, path: Path, *, durable: bool = True) -> None:
        self.path = Path(path)
        self.durable = durable
        self.path.parent.mkdir(parents=True, exist_ok=True)
        existed = self.path.exists()
        self._fh = open(self.path, "ab", buffering=0)
        self.durable_size = self.path.stat().st_size
        self.bytes_written = 0
        self.fsyncs = 0
        self.last_seq = 0
        self.rows: Dict[str, Row] = {}
        self.ops: List[Dict[str, Any]] = []
        self._recover()
        if not existed and self.durable:
            self._sync()
            fsync_dir(self.path.parent)

    # -- recovery -----------------------------------------------------------
    def _recover(self) -> None:
        size = self.path.stat().st_size
        with open(self.path, "rb") as fh:
            offset = 0
            text = fh.read()
        chunks = text.splitlines(keepends=True)
        pos = 0
        good_end = 0
        for index, chunk in enumerate(chunks):
            obj = _decode_line(chunk)
            pos += len(chunk)
            if obj is None:
                # Only a final line without its terminating newline is
                # classified as a torn write.  A complete, newline-terminated
                # record with a bad checksum is real corruption and must
                # never be silently discarded.
                if index == len(chunks) - 1 and not chunk.endswith(b"\n"):
                    break
                raise CorruptLogError(
                    f"corrupt WAL record at offset {pos - len(chunk)} in {self.path}"
                )
            self._apply(obj)
            good_end = pos
        if good_end != size:
            self._truncate(good_end)
        self.durable_size = good_end

    def _apply(self, obj: Dict[str, Any]) -> None:
        if obj.get("t") != "batch":
            raise CorruptLogError(f"unknown WAL op type {obj.get('t')!r}")
        seq = int(obj.get("seq", 0))
        if seq <= self.last_seq and self.last_seq > 0:
            raise CorruptLogError(f"non-monotonic WAL seq {seq} after {self.last_seq}")
        self.last_seq = seq
        for put in obj.get("puts", []):
            rec = Row(
                key=put["key"],
                value=put["value"],
                version=int(put["version"]),
                origin=put.get("origin", "txn"),
            )
            self.rows[rec.key] = rec
        self.ops.append(obj)

    def _truncate(self, size: int) -> None:
        self._fh.close()
        with open(self.path, "r+b") as fh:
            fh.truncate(size)
            fh.flush()
            os.fsync(fh.fileno())
        self._fh = open(self.path, "ab", buffering=0)

    # -- write path ---------------------------------------------------------
    def append(self, payload: Dict[str, Any], *, fault=None) -> None:
        data = _encode_line(payload)
        if fault:
            fault.check("wal.before_write", payload)
        self._fh.write(data)
        self.bytes_written += len(data)
        if fault:
            fault.check("wal.after_write_before_fsync", payload)
        self._sync()
        if fault:
            fault.check("wal.after_fsync", payload)
        self.durable_size = self.path.stat().st_size

    def _sync(self) -> None:
        if self.durable:
            os.fsync(self._fh.fileno())
            self.fsyncs += 1

    def simulate_power_loss(self) -> int:
        """Model machine loss: discard everything past the last fsync."""
        lost = self.path.stat().st_size - self.durable_size
        self._truncate(self.durable_size)
        if self.durable:
            fsync_dir(self.path.parent)
        return max(lost, 0)

    def close(self) -> None:
        try:
            self._fh.close()
        except (OSError, ValueError):
            pass

    # -- debug --------------------------------------------------------------
    def corrupt_tail(self, nbytes: int) -> None:
        """Replace the last ``nbytes`` with garbage, modelling a bad page."""
        size = self.path.stat().st_size
        with open(self.path, "r+b") as fh:
            fh.seek(max(size - nbytes, 0))
            fh.write(b"\x00" * nbytes)
            fh.flush()
            os.fsync(fh.fileno())
