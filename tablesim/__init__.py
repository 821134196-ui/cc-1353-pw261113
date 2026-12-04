"""A deliberately small table engine with a bulk import channel.

The point of the package is to compare three ways of getting the same
candidate records into the same table:

* online, one transaction per row (:meth:`tablesim.engine.Engine.txn_write`);
* bulk, staged in source-range shards and published shard-by-shard
  (:class:`tablesim.importer.ImportChannel`);
* sort-then-merge over the whole candidate set
  (:func:`tablesim.model.canonical_batch`).

All three must agree on the committed state because they share exactly one
conflict rule, :func:`tablesim.model.resolve`.
"""

from .engine import Engine
from .errors import (
    CorruptLogError,
    DuplicateShardConflict,
    MarkerMismatch,
    MissingManifest,
    SimulatedPowerLoss,
    StageConflict,
    ValidationError,
)
from .importer import ImportChannel
from .model import (
    Record,
    Row,
    SourceShard,
    batch_conflicts,
    canonical_batch,
    make_range_shards,
    partition_range,
    resolve,
)

__all__ = [
    "Engine",
    "ImportChannel",
    "Record",
    "Row",
    "SourceShard",
    "batch_conflicts",
    "canonical_batch",
    "make_range_shards",
    "partition_range",
    "resolve",
    "CorruptLogError",
    "DuplicateShardConflict",
    "MarkerMismatch",
    "MissingManifest",
    "SimulatedPowerLoss",
    "StageConflict",
    "ValidationError",
]
