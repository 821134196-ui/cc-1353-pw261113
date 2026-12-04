# Bulk import over a simplified table engine

## Conflict rule (one, shared)

`resolve(existing, candidate)`: a strictly higher business version wins; on a
tie the committed row wins. Both the transaction path and the import path call
it, so "import" is not a privileged writer.

## Sharding

`make_range_shards` routes source records into contiguous `[start, end)`
lexicographic ranges. A record lands in exactly one shard, so duplicate keys
always meet inside one shard and are resolved there. Shards must tile the
range: gaps and overlaps are rejected at staging and again at validation.

## Staging (durable)

For each shard the channel writes `shards/<id>.json` via write-temp + fsync +
atomic rename + directory fsync. Then it derives `manifest.json` (shard
metadata *and* the exact sha256 of each staged file, plus the canonical
winner set) and `conflicts.json` (the per-key candidate/winner index).
A resumed stage accepts identical re-delivery, collapses repeated identical
shard ids, and refuses changed content (`DuplicateShardConflict` at staging,
`MarkerMismatch` once committed).

## Publication and markers

`publish` validates first (manifest vs staged bytes, canonical set, tiling,
conflict index), then commits one shard per WAL batch, fsyncing each batch.
After the fsync it writes `shards/<id>.committed.json` (stage hash, durable
WAL offset, sequence) and updates `progress.json` atomically. `_progress`
adopts any marker whose progress update was lost, so a re-run knows exactly
which shards are durable. Re-applying a shard whose rows are already current
changes nothing and appends no WAL bytes.

## Transactions racing the import

A transaction that commits between staging and publishing goes through the
same `resolve`. A higher version beats the import; an equal or lower version
loses to whatever is committed. Because the rule ignores writer identity and
is idempotent, the outcome equals the online ordering and replay is safe.

## Costs

Online transaction: one batch + one fsync per row.
Bulk: one batch + one fsync per shard, plus two small marker/progress writes
per shard; losing duplicates inside a shard are dropped before the WAL write.
Sort-then-merge: no I/O, used as the correctness oracle.
