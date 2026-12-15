//! TPC-H data as Parquet, generated directly as Arrow with `tpchgen-arrow`.
//!
//! Layout: `<out>/<table>/part-<n>.parquet`. Each table is split into several files
//! (generated in parallel). Rows come out in primary-key order, so `orders` and
//! `lineitem` are both clustered by order key, as they would be in a lake written
//! in arrival order. Min/max statistics on the join key are therefore useful.

use std::fs::File;
use std::path::Path;
use std::time::Instant;

use anyhow::{Result, bail};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::error::ArrowError;
use datafusion::parquet::arrow::ArrowWriter;
use datafusion::parquet::basic::{Compression, ZstdLevel};
use datafusion::parquet::file::metadata::SortingColumn;
use datafusion::parquet::file::properties::WriterProperties;
use tpchgen::generators::{CustomerGenerator, LineItemGenerator, OrderGenerator};
use tpchgen_arrow::{CustomerArrow, LineItemArrow, OrderArrow};

pub const TABLES: &[&str] = &["orders", "lineitem", "customer"];

type Batches = Box<dyn Iterator<Item = Result<RecordBatch, ArrowError>> + Send>;

fn batches(table: &str, sf: f64, part: i32, parts: i32) -> Result<Batches> {
    const BATCH: usize = 8192;
    Ok(match table {
        "orders" => {
            Box::new(OrderArrow::new(OrderGenerator::new(sf, part, parts)).with_batch_size(BATCH))
        }
        "lineitem" => Box::new(
            LineItemArrow::new(LineItemGenerator::new(sf, part, parts)).with_batch_size(BATCH),
        ),
        "customer" => Box::new(
            CustomerArrow::new(CustomerGenerator::new(sf, part, parts)).with_batch_size(BATCH),
        ),
        other => bail!("unknown table {other}; supported: {}", TABLES.join(", ")),
    })
}

/// The column each generated table is sorted by.
fn sort_key(table: &str) -> Result<&'static str> {
    Ok(match table {
        "orders" => "o_orderkey",
        "lineitem" => "l_orderkey",
        "customer" => "c_custkey",
        other => bail!("unknown table {other}"),
    })
}

fn write_part(table: &str, sf: f64, part: i32, parts: i32, dir: &Path) -> Result<u64> {
    let mut iter = batches(table, sf, part, parts)?.peekable();
    let schema = match iter.peek() {
        Some(Ok(b)) => b.schema(),
        Some(Err(e)) => bail!("generating {table}: {e}"),
        None => return Ok(0),
    };
    // TPC-H generates every table in key order. Record that in the standard
    // Parquet `sorting_columns` metadata, so readers can use it without flags.
    let sort_key = sort_key(table)?;
    let sorting = vec![SortingColumn {
        column_idx: schema.index_of(sort_key)? as i32,
        descending: false,
        nulls_first: false,
    }];
    let props = WriterProperties::builder()
        .set_compression(Compression::ZSTD(ZstdLevel::try_new(1)?))
        .set_max_row_group_row_count(Some(1 << 20))
        .set_sorting_columns(Some(sorting))
        .build();
    let file = File::create(dir.join(format!("part-{part:03}.parquet")))?;
    let mut writer = ArrowWriter::try_new(file, schema, Some(props))?;
    let mut rows = 0;
    for batch in iter {
        let batch = batch?;
        rows += batch.num_rows() as u64;
        writer.write(&batch)?;
    }
    writer.close()?;
    Ok(rows)
}

/// Generate `tables` at scale factor `sf`, each split into `files` Parquet files.
pub fn generate(sf: f64, out: &Path, files: usize, tables: &[String]) -> Result<()> {
    for table in tables {
        let start = Instant::now();
        let dir = out.join(table);
        if dir.exists() {
            std::fs::remove_dir_all(&dir)?;
        }
        std::fs::create_dir_all(&dir)?;
        // Small tables at small scale factors would otherwise be split into near-empty files.
        let parts = if table == "customer" {
            files.min(4)
        } else {
            files
        } as i32;
        let rows: u64 = std::thread::scope(|s| {
            let handles: Vec<_> = (1..=parts)
                .map(|p| {
                    let dir = &dir;
                    s.spawn(move || write_part(table, sf, p, parts, dir))
                })
                .collect();
            handles
                .into_iter()
                .map(|h| h.join().expect("generator thread panicked"))
                .sum::<Result<u64>>()
        })?;
        println!(
            "{table:<10} {rows:>12} rows  {parts:>3} files  {:>6.1}s",
            start.elapsed().as_secs_f64()
        );
    }
    Ok(())
}
