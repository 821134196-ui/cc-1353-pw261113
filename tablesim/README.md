"""Bulk import channel over a simplified table engine.

The table engine is a single-writer map persisted to an append-only WAL.  The
channel accepts a source split into `[start, end)` key-range shards, stages the
shards durably with a cross-shard conflict index, validates the staged set, and
publishes one shard per WAL batch with after-commit markers that make re-runs
know exactly which shards are durable.

The one rule every writer shares is ``tablesim.model.resolve``: a strictly
higher business version wins, otherwise the committed row wins.  That makes
online transactions, bulk import, and sort-then-merge equivalent, replay safe,
and robust against an ordinary transaction that lands on an import key while
staging is in progress.
"""
