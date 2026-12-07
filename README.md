# SlateDB → Parquet → DuckDB

This demo keeps a Parquet copy of a [SlateDB](https://github.com/slatedb/slatedb)
database so DuckDB can run analytical queries over it. Two modes:

- **Export only** (`local`, `remote-no-hook`). A separate `export` process converts each
  new SST to Parquet. It uses only SlateDB's public API (`Admin`, `SstReader`, `DbReader`).
- **Compaction hook** (`remote`, the default). Compaction runs in a separate `worker`
  process, using SlateDB's distributed compaction. The worker writes the Parquet file
  of each output SST while it compacts. `export` then converts only what the hook
  missed: new L0 SSTs, and SSTs whose hook failed.

The hook is a prototype SlateDB API, `CompactionOutputObserver`, on the branch
[siddontang/slatedb@sst-output-hook](https://github.com/siddontang/slatedb/tree/sst-output-hook).
The demo builds against that branch.

## How it works

1. **Pin.** `export` creates a checkpoint and reads its manifest. Garbage collection
   keeps every SST that a checkpoint lists, so compaction cannot delete a file during
   the conversion.
2. **Convert new SSTs only.** Every SST view in the tree (L0 and sorted runs) becomes
   one Parquet file, read block by block through `SstReader`. SSTs never change, so a
   file converted in an earlier round stays valid. Each round converts only the SSTs
   that compaction or flushes created since the last round.
3. **Publish, then drop.** `export.json` lists the Parquet files for the new checkpoint
   and is replaced atomically. Files whose SST left the tree are then deleted, along
   with the previous checkpoint.
4. **Resolve in DuckDB.** Each Parquet row is one version of a key: the decoded
   columns plus SlateDB's sequence number and a delete flag. The `orders` view in
   `query.py` keeps the highest sequence number for each key and drops keys whose
   newest version is a delete. This is the same rule SlateDB applies across its LSM tree.

```
writer ──► SlateDB (S3 / local) ──► checkpoint ──► export ──► Parquet ──► DuckDB
              │  compactor                         converts only new SSTs
```

With the hook:

```
writer (coordinator) ──► SlateDB ◄── worker process: compacts, and writes
                            │          sst-<id>.parquet for each output SST
                            ▼
                       checkpoint ──► export: uses sst-<id>.parquet if present,
                                      converts the rest (L0), publishes the list
```

The hook is best effort. If it fails, the worker logs a warning and the compaction goes on.
`export` converts that SST later. A hook file that no checkpoint uses may belong to a
compaction that is not committed yet, so `export` keeps it while its SST exists. When
SlateDB's garbage collector deletes the SST, `export` deletes the file too. Unfinished
files (`.parquet.tmp`) from a crashed worker are deleted after `--orphan-secs` (default 600).

The table is fixed: `orders(order_id, customer_id, region, amount_cents, ts_ms)`.
`src/schema.rs` encodes rows into SlateDB keys and values and decodes them back.
SlateDB stores opaque bytes, so every application must supply this decoder.

## Run it

Requires Rust and [uv](https://docs.astral.sh/uv/) (for the DuckDB Python package).

```
./run.sh                          # 10M orders, compaction hook on a worker process
./run.sh 10000000 remote-no-hook  # the same worker without the hook
./run.sh 10000000 local           # compaction inside the writer, no hook
./run.sh 1000000                  # a quick run
```

The script runs three rounds. After each round it exports, runs the same aggregate
(orders and total amount per region) both through a SlateDB scan at the checkpoint
and through DuckDB, and checks that the two results match.

Single commands:

```
cargo run --release -- gen --orders 1000000 [--updates N --deletes N --settle-secs S]
                                [--remote-compaction]
cargo run --release -- worker [--no-hook]   # until Ctrl-C
cargo run --release -- export [--orphan-secs S]
cargo run --release -- scan            # the query through SlateDB
uv run --with duckdb query.py          # the query through DuckDB
```

## Results

Apple M4 (10 cores), local file system as the object store, 10M orders. Export time per
round, and what it converted:

| round | writes | `local` (no hook) | `remote` (hook on worker) |
|---|---|---|---|
| 1 | 10M new orders | 8 SSTs, 10M rows, 2.8 s | 8 from hook, 0.00 s |
| 2 | 2M new, 1M updates, 0.5M deletes; compaction runs | 8 SSTs, 3.4M rows, 0.98 s | 8 from hook, 0.00 s |
| 3 | 100k new, 50k updates, 25k deletes | 1 L0 SST, 174k rows, 0.08 s | 1 L0 SST, 174k rows, 0.06 s |

- DuckDB matched SlateDB's totals in every round and every mode. The DuckDB query took
  0.17-0.51 s. The SlateDB scan took 8-12 s.
- The hook spent 3.0 s on the worker for 22M rows (about 135 ns per row). This was
  in the worker process, not in the writer.
- The worker wrote 32 Parquet files, but the final tree used only 16. The other 16
  belonged to SSTs that a later compaction replaced. A supplier can skip such SSTs: it
  sees the destination sorted run and can return no observer.
- Write time in `gen` varied between runs (21.6-28.6 s for round 1) in all modes. It
  does not show the cost of the hook.

The SlateDB number is a single-threaded full scan that decodes each row. DuckDB reads
only the columns it needs and uses every core. The comparison shows why you would want
the Parquet copy, not which engine is faster.

## Limits

- **Freshness.** DuckDB sees the data as of the last export. Writes that are still in
  the WAL or the memtable are missing (`gen` flushes the memtable before it exits).
- **Query cost.** The view merges every version of a key across sorted runs. That is
  cheap when most data sits in the oldest run, as it does after compaction.
- **Not handled:** merge operands (the exporter and the hook refuse them) and TTL expiry
  (expired rows still appear until compaction drops them).
- **Old files go at once.** `export` deletes the files of the previous checkpoint right
  after it publishes the new list. A DuckDB query that started before can lose a file.
  A real exporter would keep them for one more round.
- **Trivial moves.** If `enable_trivial_move` is on, the coordinator moves some SSTs
  without a rewrite, so no hook runs. `export` converts them.
- The Parquet files live on the local disk here. With S3, `export` would write them
  next to the database, and DuckDB's `httpfs` extension would read them.

## What we learned about SlateDB

- `SstReader::read_block` reads the SST index again on every call unless the reader
  has a cache. Without one, exporting 13.6M rows took 70 s instead of 4.3 s. The exporter
  passes a meta-block cache.
- Without a hook, the exporter reads every SST that the compactor has just written.
  The prototype hook removes that second read for compacted SSTs
  ([slatedb#1448](https://github.com/slatedb/slatedb/issues/1448) asks for SST-to-Parquet
  export).
