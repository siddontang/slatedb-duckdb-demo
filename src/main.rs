//! Demo: keep a Parquet copy of a SlateDB database for DuckDB.
//!
//! `gen` writes orders into SlateDB. `export` is a separate process beside
//! SlateDB's compactor: it pins a checkpoint, converts every SST that the
//! checkpoint lists and that has no Parquet file yet, and drops Parquet files
//! whose SST left the tree. `scan` runs the demo query through SlateDB, and
//! `query.py` runs it through DuckDB over the Parquet files.
//!
//! With `gen --remote-compaction`, compaction runs in a separate `worker`
//! process. The worker writes the Parquet file of each output SST while it
//! compacts (see `observer.rs`), so `export` converts only what the hook
//! missed: L0 SSTs and SSTs whose hook failed.

mod observer;
mod schema;

use std::collections::{BTreeMap, BTreeSet};
use std::ops::RangeBounds;
use std::path::{Path as FsPath, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use arrow::array::{ArrayRef, BooleanBuilder, Int32Builder, Int64Builder, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;
use clap::{Parser, Subcommand};
use futures::StreamExt;
use parquet::arrow::ArrowWriter;
use parquet::basic::{Compression, ZstdLevel};
use parquet::file::properties::WriterProperties;
use rand::{rngs::StdRng, Rng, SeedableRng};
use serde::{Deserialize, Serialize};
use slatedb::admin::Admin;
use slatedb::config::{
    CheckpointOptions, CompactorOptions, FlushOptions, FlushType, PutOptions, Settings,
    WriteOptions,
};
use slatedb::object_store::local::LocalFileSystem;
use slatedb::object_store::{ObjectStore, ObjectStoreExt};
use slatedb::{
    CompactionWorkerBuilder, Db, DbReaderBuilder, DbReaderMode, SstReader, ValueDeletable,
    WriteBatch,
};

use schema::{Order, REGIONS};

const DB_PATH: &str = "orders";
const BLOCK_READS_IN_FLIGHT: usize = 64;

#[derive(Parser)]
struct Cli {
    /// Directory holding the object store, the Parquet files and demo state.
    #[arg(long, default_value = "data", global = true)]
    data: PathBuf,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Write new orders, update and delete some existing ones, then flush.
    Gen {
        #[arg(long, default_value_t = 1_000_000)]
        orders: u64,
        #[arg(long, default_value_t = 0)]
        updates: u64,
        #[arg(long, default_value_t = 0)]
        deletes: u64,
        #[arg(long, default_value_t = 1)]
        seed: u64,
        /// L0 SST size in MiB (small values give more SSTs and compactions).
        #[arg(long, default_value_t = 16)]
        l0_mib: usize,
        /// Seconds to keep the DB open after writing, so compaction can run.
        #[arg(long, default_value_t = 0)]
        settle_secs: u64,
        /// Run no compaction worker in this process. A `worker` process runs
        /// the compactions that this process schedules.
        #[arg(long)]
        remote_compaction: bool,
    },
    /// Run a standalone compaction worker that writes a Parquet file for each
    /// output SST. Stops on Ctrl-C.
    Worker {
        /// Run without the Parquet hook, to measure what the hook costs.
        #[arg(long)]
        no_hook: bool,
    },
    /// Pin a new checkpoint and bring the Parquet copy up to date with it.
    Export {
        /// Delete unfinished hook files (`.parquet.tmp`) older than this. A
        /// worker that crashed during an SST leaves one behind.
        #[arg(long, default_value_t = 600)]
        orphan_secs: u64,
    },
    /// Run the demo query through SlateDB at the exported checkpoint.
    Scan,
}

#[derive(Default, Serialize, Deserialize)]
struct GenState {
    next_id: u64,
}

/// What the Parquet directory holds. DuckDB reads only the files listed here.
#[derive(Default, Serialize, Deserialize)]
struct ExportState {
    checkpoint_id: Option<uuid::Uuid>,
    manifest_id: u64,
    /// view id -> Parquet file name. A view is an SST (or a key range of one)
    /// in the checkpoint's LSM tree.
    files: BTreeMap<String, String>,
}

fn object_store(data: &FsPath) -> Result<Arc<dyn ObjectStore>> {
    let root = data.join("store");
    std::fs::create_dir_all(&root)?;
    Ok(Arc::new(LocalFileSystem::new_with_prefix(&root)?))
}

fn read_json<T: Default + for<'a> Deserialize<'a>>(path: &FsPath) -> Result<T> {
    match std::fs::read(path) {
        Ok(b) => Ok(serde_json::from_slice(&b)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(T::default()),
        Err(e) => Err(e.into()),
    }
}

/// Writes `path` atomically: readers see the old or the new file, never a part.
fn write_atomic(path: &FsPath, bytes: &[u8]) -> Result<()> {
    let tmp = path.with_extension("tmp");
    std::fs::write(&tmp, bytes)?;
    std::fs::rename(&tmp, path)?;
    Ok(())
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    std::fs::create_dir_all(&cli.data)?;
    match cli.cmd {
        Cmd::Gen {
            orders,
            updates,
            deletes,
            seed,
            l0_mib,
            settle_secs,
            remote_compaction,
        } => {
            gen(
                &cli.data,
                orders,
                updates,
                deletes,
                seed,
                l0_mib,
                settle_secs,
                remote_compaction,
            )
            .await
        }
        Cmd::Worker { no_hook } => worker(&cli.data, no_hook).await,
        Cmd::Export { orphan_secs } => export(&cli.data, orphan_secs).await,
        Cmd::Scan => scan(&cli.data).await,
    }
}

#[allow(clippy::too_many_arguments)]
async fn gen(
    data: &FsPath,
    orders: u64,
    updates: u64,
    deletes: u64,
    seed: u64,
    l0_mib: usize,
    settle_secs: u64,
    remote_compaction: bool,
) -> Result<()> {
    let state_path = data.join("gen.json");
    let mut state: GenState = read_json(&state_path)?;
    let mut settings = Settings {
        l0_sst_size_bytes: l0_mib << 20,
        ..Settings::default()
    };
    if remote_compaction {
        // The coordinator still runs here and schedules compactions. A
        // separate `worker` process claims and runs them.
        settings.compactor_options = Some(CompactorOptions {
            worker: None,
            ..CompactorOptions::default()
        });
    }
    let db = Db::builder(DB_PATH, object_store(data)?)
        .with_settings(settings)
        .build()
        .await?;
    let mut rng = StdRng::seed_from_u64(seed ^ state.next_id);
    let started = Instant::now();
    let base_ts = 1_767_225_600_000i64; // 2026-01-01T00:00:00Z
    let write_opts = WriteOptions::default();
    let put_opts = PutOptions::default();

    let mut batch = WriteBatch::new();
    let mut in_batch = 0;
    let ops = orders + updates + deletes;
    for i in 0..ops {
        if i < orders {
            let id = state.next_id + i;
            let o = Order {
                order_id: id,
                customer_id: rng.gen_range(0..100_000),
                region: rng.gen_range(0..REGIONS.len() as u32),
                amount_cents: rng.gen_range(100..100_000),
                ts_ms: base_ts + id as i64 * 10,
            };
            batch.put_with_options(schema::key(id), schema::value(&o), &put_opts);
        } else {
            let known = state.next_id + orders;
            if known == 0 {
                break;
            }
            let id = rng.gen_range(0..known);
            if i < orders + updates {
                let o = Order {
                    order_id: id,
                    customer_id: rng.gen_range(0..100_000),
                    region: rng.gen_range(0..REGIONS.len() as u32),
                    amount_cents: rng.gen_range(100..100_000),
                    ts_ms: base_ts + id as i64 * 10,
                };
                batch.put_with_options(schema::key(id), schema::value(&o), &put_opts);
            } else {
                batch.delete(schema::key(id));
            }
        }
        in_batch += 1;
        if in_batch == 1000 {
            db.write_with_options(
                std::mem::replace(&mut batch, WriteBatch::new()),
                &write_opts,
            )
            .await?;
            in_batch = 0;
        }
    }
    if in_batch > 0 {
        db.write_with_options(batch, &write_opts).await?;
    }
    // Move everything into SSTs. The exporter reads only SSTs, never the WAL
    // or the memtable.
    db.flush_with_options(FlushOptions {
        flush_type: FlushType::MemTable,
    })
    .await?;
    state.next_id += orders;
    write_atomic(&state_path, &serde_json::to_vec_pretty(&state)?)?;
    println!(
        "gen: {orders} new, {updates} updates, {deletes} deletes in {:.1}s; next order id {}",
        started.elapsed().as_secs_f64(),
        state.next_id
    );
    if settle_secs > 0 {
        tokio::time::sleep(Duration::from_secs(settle_secs)).await;
    }
    db.close().await?;
    Ok(())
}

fn writer_props() -> Result<WriterProperties> {
    Ok(WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(3)?))
        .build())
}

fn parquet_schema() -> Arc<Schema> {
    Arc::new(Schema::new(vec![
        Field::new("order_id", DataType::Int64, false),
        Field::new("customer_id", DataType::Int32, true),
        Field::new("region", DataType::Utf8, true),
        Field::new("amount_cents", DataType::Int64, true),
        Field::new("ts_ms", DataType::Int64, true),
        // Resolution columns: DuckDB keeps the highest seq of each order_id
        // and drops it if that version is a delete.
        Field::new("seq", DataType::Int64, false),
        Field::new("deleted", DataType::Boolean, false),
    ]))
}

struct Columns {
    order_id: Int64Builder,
    customer_id: Int32Builder,
    region: StringBuilder,
    amount_cents: Int64Builder,
    ts_ms: Int64Builder,
    seq: Int64Builder,
    deleted: BooleanBuilder,
    rows: usize,
}

impl Columns {
    fn new() -> Self {
        Columns {
            order_id: Int64Builder::new(),
            customer_id: Int32Builder::new(),
            region: StringBuilder::new(),
            amount_cents: Int64Builder::new(),
            ts_ms: Int64Builder::new(),
            seq: Int64Builder::new(),
            deleted: BooleanBuilder::new(),
            rows: 0,
        }
    }

    fn push(&mut self, key: &[u8], value: &ValueDeletable, seq: u64) -> Result<()> {
        match value {
            ValueDeletable::Value(v) => {
                let o = schema::decode(key, v)?;
                self.order_id.append_value(o.order_id as i64);
                self.customer_id.append_value(o.customer_id as i32);
                self.region.append_value(REGIONS[o.region as usize]);
                self.amount_cents.append_value(o.amount_cents);
                self.ts_ms.append_value(o.ts_ms);
                self.deleted.append_value(false);
            }
            ValueDeletable::Tombstone => {
                self.order_id.append_value(schema::decode_key(key)? as i64);
                self.customer_id.append_null();
                self.region.append_null();
                self.amount_cents.append_null();
                self.ts_ms.append_null();
                self.deleted.append_value(true);
            }
            ValueDeletable::Merge(_) => bail!("merge operands are not supported by this demo"),
        }
        self.seq.append_value(seq as i64);
        self.rows += 1;
        Ok(())
    }

    fn finish(mut self) -> Result<RecordBatch> {
        let cols: Vec<ArrayRef> = vec![
            Arc::new(self.order_id.finish()),
            Arc::new(self.customer_id.finish()),
            Arc::new(self.region.finish()),
            Arc::new(self.amount_cents.finish()),
            Arc::new(self.ts_ms.finish()),
            Arc::new(self.seq.finish()),
            Arc::new(self.deleted.finish()),
        ];
        Ok(RecordBatch::try_new(parquet_schema(), cols)?)
    }
}

/// Converts one SST view to one Parquet file. Returns the number of rows.
async fn convert(
    reader: &SstReader,
    view: &slatedb::manifest::SsTableView,
    out: &FsPath,
) -> Result<usize> {
    let sst = reader.open_with_handle(view.sst.clone())?;
    let index = sst.index().await?;
    let range = view.visible_range();
    let props = writer_props()?;
    let tmp = out.with_extension("parquet.tmp");
    let mut writer =
        ArrowWriter::try_new(std::fs::File::create(&tmp)?, parquet_schema(), Some(props))?;
    let mut rows = 0;
    let mut cols = Columns::new();
    // Blocks are small object-store reads, so keep many in flight.
    let sst = &sst;
    let mut blocks = futures::stream::iter(0..index.len())
        .map(|block| async move { sst.read_block(block).await })
        .buffered(BLOCK_READS_IN_FLIGHT);
    while let Some(block) = blocks.next().await {
        for row in block? {
            if let Some(r) = &range {
                if !r.contains(&row.key) {
                    continue;
                }
            }
            cols.push(&row.key, &row.value, row.seq)?;
        }
        if cols.rows >= 64 * 1024 {
            rows += cols.rows;
            writer.write(&std::mem::replace(&mut cols, Columns::new()).finish()?)?;
        }
    }
    rows += cols.rows;
    if cols.rows > 0 {
        writer.write(&cols.finish()?)?;
    }
    writer.close()?;
    std::fs::rename(&tmp, out)?;
    Ok(rows)
}

async fn worker(data: &FsPath, no_hook: bool) -> Result<()> {
    let parquet_dir = data.join("parquet");
    std::fs::create_dir_all(&parquet_dir)?;
    let supplier = Arc::new(observer::ParquetObserverSupplier::new(parquet_dir));
    let mut builder = CompactionWorkerBuilder::new(DB_PATH, object_store(data)?);
    if !no_hook {
        builder = builder.with_output_observer_supplier(supplier.clone());
    }
    let worker = builder.build().await?;
    println!("worker: running; Ctrl-C to stop");
    tokio::select! {
        r = worker.run() => r?,
        _ = tokio::signal::ctrl_c() => worker.stop().await?,
    }
    println!("worker: stopped; {}", supplier.stats());
    Ok(())
}

async fn export(data: &FsPath, orphan_secs: u64) -> Result<()> {
    let started = Instant::now();
    let store = object_store(data)?;
    let parquet_dir = data.join("parquet");
    std::fs::create_dir_all(&parquet_dir)?;
    let state_path = data.join("export.json");
    let old: ExportState = read_json(&state_path)?;

    // 1. Pin the current tree. GC keeps every SST a checkpoint lists, so the
    //    conversion below cannot lose a file to compaction.
    let admin = Admin::builder(DB_PATH, store.clone()).build();
    let cp = admin
        .create_detached_checkpoint(&CheckpointOptions {
            lifetime: Some(Duration::from_secs(3600)),
            ..CheckpointOptions::default()
        })
        .await?;
    let manifest = admin
        .read_manifest(Some(cp.manifest_id))
        .await?
        .context("checkpoint manifest is missing")?;

    // 2. Every SST view in the tree: L0 first, then the sorted runs.
    let mut views = Vec::new();
    views.extend(manifest.l0().iter().cloned());
    for run in manifest.compacted() {
        views.extend(run.sst_views().iter().cloned());
    }

    // 3. Convert the views that have no Parquet file yet. SSTs never change,
    //    so a file made in an earlier round is still correct.
    // SstReader::read_block looks up the SST index on every call, so give it
    // a cache for index and filter blocks. Data blocks are read once anyway.
    let meta_cache: Arc<dyn slatedb::db_cache::DbCache> = Arc::new(
        slatedb::db_cache::SplitCache::new()
            .with_meta_cache(Some(Arc::new(slatedb::db_cache::foyer::FoyerCache::new())))
            .build(),
    );
    let reader = SstReader::new(DB_PATH, store.clone(), Some(meta_cache), None);
    let mut files = BTreeMap::new();
    let (mut converted, mut from_hook, mut kept, mut rows) = (0, 0, 0, 0);
    for view in &views {
        let id = view.id.to_string();
        if let Some(name) = old.files.get(&id) {
            files.insert(id, name.clone());
            kept += 1;
            continue;
        }
        // The compaction worker may have written this SST's file already. It
        // covers the whole SST, so use it only for views of the whole SST.
        let hook_name = observer::file_name(view.sst.id.value());
        if view.visible_range().is_none() && parquet_dir.join(&hook_name).exists() {
            files.insert(id, hook_name);
            from_hook += 1;
            continue;
        }
        let name = format!("{id}.parquet");
        rows += convert(&reader, view, &parquet_dir.join(&name)).await?;
        files.insert(id, name);
        converted += 1;
    }

    // 4. Publish the new file list, then drop what the tree no longer has.
    let new = ExportState {
        checkpoint_id: Some(cp.id),
        manifest_id: cp.manifest_id,
        files,
    };
    write_atomic(&state_path, &serde_json::to_vec_pretty(&new)?)?;
    let live: BTreeSet<&String> = new.files.values().collect();
    let mut removed = 0;
    for name in old.files.values() {
        if !live.contains(name) {
            std::fs::remove_file(parquet_dir.join(name)).ok();
            removed += 1;
        }
    }
    // Hook files that this checkpoint does not use. A file whose SST still
    // exists may belong to a compaction that is not committed yet, so keep it.
    // Once SlateDB's garbage collector deletes the SST, delete its file too.
    // This follows SlateDB's own rules for checkpoints and failed compactions.
    let mut orphans = 0;
    for entry in std::fs::read_dir(&parquet_dir)? {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let Some(hook) = observer::parse_hook_file(&name) else {
            continue;
        };
        if live.contains(&&name) {
            continue;
        }
        let orphan = match hook {
            observer::HookFile::Finished(sst_id) => {
                let sst = slatedb::object_store::path::Path::from(format!(
                    "{DB_PATH}/compacted/{sst_id}.sst"
                ));
                match store.head(&sst).await {
                    Ok(_) => false,
                    Err(slatedb::object_store::Error::NotFound { .. }) => true,
                    Err(e) => return Err(e.into()),
                }
            }
            observer::HookFile::Unfinished => {
                let age = entry.metadata()?.modified()?.elapsed().unwrap_or_default();
                age > Duration::from_secs(orphan_secs)
            }
        };
        if orphan {
            std::fs::remove_file(entry.path()).ok();
            orphans += 1;
        }
    }
    if let Some(id) = old.checkpoint_id {
        admin.delete_checkpoint(id).await.ok();
    }
    println!(
        "export: manifest {} ({} L0 + {} sorted runs): converted {converted} SSTs ({rows} rows), from hook {from_hook}, kept {kept}, removed {removed}, orphans removed {orphans} in {:.2}s",
        cp.manifest_id,
        manifest.l0().len(),
        manifest.compacted().len(),
        started.elapsed().as_secs_f64()
    );
    Ok(())
}

async fn scan(data: &FsPath) -> Result<()> {
    let state: ExportState = read_json(&data.join("export.json"))?;
    let Some(cp) = state.checkpoint_id else {
        bail!("run export first");
    };
    let started = Instant::now();
    let reader = DbReaderBuilder::new(DB_PATH, object_store(data)?)
        .with_reader_mode(DbReaderMode::Checkpoint(cp))
        .build()
        .await?;
    let mut iter = reader.scan(..).await?;
    let mut agg: BTreeMap<&str, (u64, i64)> = BTreeMap::new();
    while let Some(kv) = iter.next().await? {
        let o = schema::decode(&kv.key, &kv.value)?;
        let e = agg.entry(REGIONS[o.region as usize]).or_default();
        e.0 += 1;
        e.1 += o.amount_cents;
    }
    let secs = started.elapsed().as_secs_f64();
    println!("region   orders  amount_cents");
    for (region, (n, sum)) in &agg {
        println!("{region:<8} {n:>7} {sum:>13}");
    }
    println!("slatedb scan: {secs:.2}s");
    reader.close().await?;
    Ok(())
}
