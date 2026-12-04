"""Error types shared by the table engine and the bulk import channel."""


class TableSimError(Exception):
    """Base error."""


class CorruptLogError(TableSimError):
    """The table WAL contains corruption that is not a recoverable torn tail."""


class ValidationError(TableSimError):
    """A staged import failed publish validation."""


class StageConflict(TableSimError):
    """A re-stage attempt disagrees with the already staged manifest."""


class DuplicateShardConflict(TableSimError):
    """The same shard id was supplied twice with different contents."""


class MissingManifest(TableSimError):
    """publish/resume was called before staging completed."""


class MarkerMismatch(TableSimError):
    """A shard commit marker does not match the staged shard."""


class SimulatedPowerLoss(TableSimError):
    """Raised by a fault hook to model the process disappearing."""
