//! Writes one Parquet file for each SST that compaction outputs.
//!
//! The compaction worker calls the observer with each row it writes to an
//! output SST. The observer encodes the rows into the same columns as
//! `export`, and names the file after the SST ID. `export` then finds the file
//! and does not read the SST again.
//!
//! Errors only cost speed: the worker logs them and drops the observer, and
//! `export` converts that SST from the SST itself.

use std::fs::File;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use parquet::arrow::ArrowWriter;
use slatedb::manifest::SsTableHandle;
use slatedb::{
    CompactionOutputContext, CompactionOutputObserver, CompactionOutputObserverError,
    CompactionOutputObserverSupplier, RowEntry,
};
use ulid::Ulid;

use crate::{parquet_schema, writer_props, Columns};

const BATCH_ROWS: usize = 64 * 1024;

/// The name of the hook file for an SST.
pub fn file_name(sst_id: Ulid) -> String {
    format!("sst-{sst_id}.parquet")
}

/// A file the observer writes.
pub enum HookFile {
    /// `sst-<id>.parquet`: the Parquet file of SST `<id>`.
    Finished(Ulid),
    /// `sst-<id>.parquet.tmp`: a file the observer has not finished.
    Unfinished,
}

/// Parses the name of a file the observer writes. Returns `None` for other files.
pub fn parse_hook_file(name: &str) -> Option<HookFile> {
    let rest = name.strip_prefix("sst-")?;
    if rest.ends_with(".parquet.tmp") {
        return Some(HookFile::Unfinished);
    }
    rest.strip_suffix(".parquet")?
        .parse()
        .ok()
        .map(HookFile::Finished)
}

#[derive(Default)]
struct Stats {
    files: AtomicU64,
    rows: AtomicU64,
    failed: AtomicU64,
    encode_ns: AtomicU64,
}

pub struct ParquetObserverSupplier {
    dir: PathBuf,
    stats: Arc<Stats>,
}

impl ParquetObserverSupplier {
    pub fn new(dir: PathBuf) -> Self {
        Self {
            dir,
            stats: Arc::default(),
        }
    }

    pub fn stats(&self) -> String {
        let s = &self.stats;
        format!(
            "wrote {} Parquet files ({} rows), {} failed, {:.2}s spent in the hook",
            s.files.load(Ordering::Relaxed),
            s.rows.load(Ordering::Relaxed),
            s.failed.load(Ordering::Relaxed),
            Duration::from_nanos(s.encode_ns.load(Ordering::Relaxed)).as_secs_f64()
        )
    }
}

#[async_trait]
impl CompactionOutputObserverSupplier for ParquetObserverSupplier {
    async fn create_observer(
        &self,
        context: &CompactionOutputContext,
    ) -> Result<Option<Box<dyn CompactionOutputObserver>>, CompactionOutputObserverError> {
        let path = self.dir.join(file_name(context.sst_id));
        let tmp = path.with_extension("parquet.tmp");
        let file = File::create(&tmp).map_err(err)?;
        let writer = ArrowWriter::try_new(
            file,
            parquet_schema(),
            Some(writer_props().map_err(any_err)?),
        )
        .map_err(err)?;
        Ok(Some(Box::new(ParquetObserver {
            path,
            tmp,
            writer: Some(writer),
            cols: Columns::new(),
            rows: 0,
            spent: Duration::ZERO,
            stats: self.stats.clone(),
        })))
    }
}

struct ParquetObserver {
    path: PathBuf,
    tmp: PathBuf,
    writer: Option<ArrowWriter<File>>,
    cols: Columns,
    rows: u64,
    spent: Duration,
    stats: Arc<Stats>,
}

impl ParquetObserver {
    fn write_batch(&mut self) -> anyhow::Result<()> {
        let cols = std::mem::replace(&mut self.cols, Columns::new());
        if let Some(w) = self.writer.as_mut() {
            w.write(&cols.finish()?)?;
        }
        Ok(())
    }

    fn fail(&mut self, e: impl std::fmt::Display) -> CompactionOutputObserverError {
        self.stats.failed.fetch_add(1, Ordering::Relaxed);
        CompactionOutputObserverError(e.to_string().into())
    }
}

#[async_trait]
impl CompactionOutputObserver for ParquetObserver {
    fn observe(&mut self, entry: &RowEntry) -> Result<(), CompactionOutputObserverError> {
        let started = Instant::now();
        let r = self
            .cols
            .push(&entry.key, &entry.value, entry.seq)
            .and_then(|()| {
                self.rows += 1;
                if self.cols.rows >= BATCH_ROWS {
                    self.write_batch()
                } else {
                    Ok(())
                }
            });
        self.spent += started.elapsed();
        r.map_err(|e| self.fail(e))
    }

    async fn finish(
        mut self: Box<Self>,
        _sst: &SsTableHandle,
    ) -> Result<(), CompactionOutputObserverError> {
        let started = Instant::now();
        let r = (|| -> anyhow::Result<()> {
            if self.cols.rows > 0 {
                self.write_batch()?;
            }
            self.writer.take().expect("writer").close()?;
            std::fs::rename(&self.tmp, &self.path)?;
            Ok(())
        })();
        self.spent += started.elapsed();
        if let Err(e) = r {
            return Err(self.fail(e));
        }
        let s = &self.stats;
        s.files.fetch_add(1, Ordering::Relaxed);
        s.rows.fetch_add(self.rows, Ordering::Relaxed);
        s.encode_ns
            .fetch_add(self.spent.as_nanos() as u64, Ordering::Relaxed);
        Ok(())
    }
}

impl Drop for ParquetObserver {
    /// Removes the unfinished file when the worker abandons the SST or the
    /// observer fails.
    fn drop(&mut self) {
        if self.writer.is_some() || !self.path.exists() {
            std::fs::remove_file(&self.tmp).ok();
        }
    }
}

fn err(e: impl std::error::Error + Send + Sync + 'static) -> CompactionOutputObserverError {
    CompactionOutputObserverError(Box::new(e))
}

fn any_err(e: anyhow::Error) -> CompactionOutputObserverError {
    CompactionOutputObserverError(e.into())
}
