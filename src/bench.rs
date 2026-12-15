//! Join benchmark runner.
//!
//! Each query runs in its own child process (`vayudb run-query ...`). The child
//! reports its wall-clock times and its peak resident memory (VmHWM), so one query's
//! memory use cannot leak into the next query's measurement.

use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::Instant;

use anyhow::{Context, Result, bail};
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::util::display::{ArrayFormatter, FormatOptions};
use datafusion::prelude::SessionContext;
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, Debug, Clone)]
pub struct QueryReport {
    pub name: String,
    /// Wall-clock time of each measured run (after one warm-up run), in milliseconds.
    pub times_ms: Vec<f64>,
    /// Peak resident memory of the process running the query, in MiB.
    pub peak_rss_mib: f64,
    pub rows: usize,
    /// Compact rendering of the result, to compare answers across engines.
    pub result: String,
}

impl QueryReport {
    pub fn median_ms(&self) -> f64 {
        let mut t = self.times_ms.clone();
        t.sort_by(f64::total_cmp);
        t[t.len() / 2]
    }
}

/// Peak resident set size of this process so far, in MiB (Linux only).
pub fn peak_rss_mib() -> f64 {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))
                .and_then(|l| l.split_whitespace().nth(1))
                .and_then(|kb| kb.parse::<f64>().ok())
        })
        .map(|kb| kb / 1024.0)
        .unwrap_or(f64::NAN)
}

/// Render up to 5 rows as "a|b; c|d", to check that engines agree.
pub fn summarize(batches: &[RecordBatch]) -> Result<String> {
    let options = FormatOptions::default().with_null("NULL");
    let mut rows = Vec::new();
    'outer: for batch in batches {
        let formatters = batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            if rows.len() == 5 {
                rows.push("...".to_string());
                break 'outer;
            }
            let cells: Vec<String> = formatters
                .iter()
                .map(|f| f.value(row).to_string())
                .collect();
            rows.push(cells.join("|"));
        }
    }
    Ok(rows.join("; "))
}

/// Run one query `runs` times after a warm-up run (used inside the child process).
pub async fn run_query(
    ctx: &SessionContext,
    name: &str,
    sql: &str,
    runs: usize,
) -> Result<QueryReport> {
    let mut times_ms = Vec::with_capacity(runs);
    let mut last = Vec::new();
    for i in 0..=runs {
        let start = Instant::now();
        let batches = ctx.sql(sql).await?.collect().await?;
        let elapsed = start.elapsed().as_secs_f64() * 1000.0;
        if i > 0 {
            times_ms.push(elapsed);
        }
        last = batches;
    }
    Ok(QueryReport {
        name: name.to_string(),
        times_ms,
        peak_rss_mib: peak_rss_mib(),
        rows: last.iter().map(|b| b.num_rows()).sum(),
        result: summarize(&last)?,
    })
}

/// The benchmark's .sql files, sorted by name, optionally filtered by a substring.
pub fn query_files(dir: &Path, only: Option<&str>) -> Result<Vec<PathBuf>> {
    let mut files: Vec<PathBuf> = std::fs::read_dir(dir)
        .with_context(|| format!("cannot read query directory {}", dir.display()))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|e| e == "sql"))
        .filter(|p| only.is_none_or(|o| p.file_stem().unwrap().to_string_lossy().contains(o)))
        .collect();
    files.sort();
    if files.is_empty() {
        bail!("no .sql files in {}", dir.display());
    }
    Ok(files)
}

/// Run every query in a separate child process and collect the reports.
pub fn run_all(files: &[PathBuf], runs: usize, engine_args: &[String]) -> Result<Vec<QueryReport>> {
    let exe = std::env::current_exe()?;
    println!(
        "{:<24} {:>10} {:>10} {:>10} {:>8}  result",
        "query", "median ms", "min ms", "peak MiB", "rows"
    );
    let mut reports = Vec::new();
    for file in files {
        let output = Command::new(&exe)
            .arg("run-query")
            .arg("--file")
            .arg(file)
            .arg("--runs")
            .arg(runs.to_string())
            .args(engine_args)
            .output()?;
        let name = file.file_stem().unwrap().to_string_lossy().to_string();
        if !output.status.success() {
            let err = String::from_utf8_lossy(&output.stderr);
            println!(
                "{name:<24} FAILED: {}",
                err.trim().lines().last().unwrap_or("unknown error")
            );
            continue;
        }
        let report: QueryReport = serde_json::from_slice(&output.stdout)
            .with_context(|| format!("bad report from child for {name}"))?;
        let min = report
            .times_ms
            .iter()
            .cloned()
            .fold(f64::INFINITY, f64::min);
        println!(
            "{:<24} {:>10.1} {:>10.1} {:>10.0} {:>8}  {}",
            report.name,
            report.median_ms(),
            min,
            report.peak_rss_mib,
            report.rows,
            report.result
        );
        reports.push(report);
    }
    Ok(reports)
}
