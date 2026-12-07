# SlateDB → Parquet → DuckDB

This demo keeps a Parquet copy of a [SlateDB](https://github.com/slatedb/slatedb)
database so DuckDB can run analytical queries over it. A separate process, running
beside SlateDB's compactor, does the conversion. SlateDB itself is unchanged; the demo
uses only its public API (`Admin`, `SstReader`, `DbReader`).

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

The table is fixed: `orders(order_id, customer_id, region, amount_cents, ts_ms)`.
`src/schema.rs` encodes rows into SlateDB keys and values and decodes them back.
SlateDB stores opaque bytes, so every application must supply this decoder.

## Run it

Requires Rust and [uv](https://docs.astral.sh/uv/) (for the DuckDB Python package).

```
./run.sh            # 10M orders; ./run.sh 1000000 for a quick run
```

The script runs three rounds. After each round it exports, runs the same aggregate
(orders and total amount per region) both through a SlateDB scan at the checkpoint
and through DuckDB, and checks that the two results match.

Single commands:

```
cargo run --release -- gen --orders 1000000 [--updates N --deletes N --settle-secs S]
cargo run --release -- export
cargo run --release -- scan            # the query through SlateDB
uv run --with duckdb query.py          # the query through DuckDB
```

## Results

Apple M4 (10 cores), local file system as the object store, SlateDB 0.18.1:

| round | writes | export | DuckDB query | SlateDB scan |
|---|---|---|---:|---:|
| 1 | 10M new orders | 8 SSTs, 10M rows, 3.3 s | 0.17 s | 11.5 s |
| 2 | 2M new, 1M updates, 0.5M deletes; compaction runs | 8 new SSTs (3.4M rows), 8 kept, 1.2 s | 0.26 s | 14.9 s |
| 3 | 100k new, 50k updates, 25k deletes | 1 new L0 SST (174k rows), 16 kept, 0.07 s | 0.31 s | 15.4 s |

DuckDB matched SlateDB's totals in every round. The SlateDB number is a
single-threaded full scan that decodes each row; DuckDB reads only the columns it needs
and uses every core. The comparison shows why you would want the Parquet copy, not
which engine is faster.

## Limits

- **Freshness.** DuckDB sees the data as of the last export. Writes that are still in
  the WAL or the memtable are missing (`gen` flushes the memtable before it exits).
- **Query cost.** The view merges every version of a key across sorted runs. That is
  cheap when most data sits in the oldest run, as it does after compaction.
- **Not handled:** merge operands (the exporter refuses them) and TTL expiry
  (expired rows still appear until compaction drops them).
- The Parquet files live on the local disk here. With S3, `export` would write them
  next to the database, and DuckDB's `httpfs` extension would read them.

## What we learned about SlateDB

- `SstReader::read_block` reads the SST index again on every call unless the reader
  has a cache. Without one, exporting 13.6M rows took 70 s instead of 4.3 s. The exporter
  passes a meta-block cache.
- The exporter reads every SST that the compactor has just written, so it reads the
  same data twice. A hook that hands each finished output SST to user code would let
  the conversion reuse the compactor's rows
  ([slatedb#1448](https://github.com/slatedb/slatedb/issues/1448) asks for SST-to-Parquet
  export).
