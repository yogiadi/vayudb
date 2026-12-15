use std::path::PathBuf;

// Optional (`--features mimalloc`). Benchmarked: no faster than the system
// allocator on the join suite, and it keeps 10-60% more memory resident.
#[cfg(feature = "mimalloc")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

use std::time::Instant;

use anyhow::{Result, anyhow};
use clap::{Args, Parser, Subcommand};
use datafusion::arrow::util::pretty::pretty_format_batches;
use vayudb::{bench, datagen, engine};

#[derive(Parser)]
#[command(
    name = "vayudb",
    version,
    about = "A join-focused query engine on Apache DataFusion"
)]
struct Cli {
    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Generate TPC-H tables as Parquet files
    Gen {
        /// TPC-H scale factor (1 = about 6 million lineitem rows)
        #[arg(long, default_value_t = 1.0)]
        sf: f64,
        /// Output directory; each table goes into its own sub-directory
        #[arg(long)]
        out: PathBuf,
        /// Number of Parquet files per table
        #[arg(long, default_value_t = 8)]
        files: usize,
        #[arg(
            long,
            value_delimiter = ',',
            default_value = "orders,lineitem,customer"
        )]
        tables: Vec<String>,
    },
    /// Run one SQL statement and print the result
    Sql {
        query: String,
        /// Print EXPLAIN ANALYZE output (plan with per-operator metrics) instead
        #[arg(long)]
        analyze: bool,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// Run the join benchmark: every .sql file in a directory, each in its own process
    Bench {
        #[arg(long, default_value = "benchmarks/joins")]
        queries: PathBuf,
        /// Measured runs per query (after one warm-up run)
        #[arg(long, default_value_t = 3)]
        runs: usize,
        /// Only run queries whose file name contains this text
        #[arg(long)]
        only: Option<String>,
        /// Also write the reports to this JSON file
        #[arg(long)]
        json: Option<PathBuf>,
        #[command(flatten)]
        engine: EngineArgs,
    },
    /// (internal) run one benchmark query and print a JSON report
    #[command(hide = true)]
    RunQuery {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        runs: usize,
        #[command(flatten)]
        engine: EngineArgs,
    },
}

#[derive(Args, Clone)]
struct EngineArgs {
    /// Directory with one sub-directory of Parquet files per table
    #[arg(long)]
    data: PathBuf,
    /// Memory limit for query execution, e.g. 2g
    #[arg(long)]
    memory_limit: Option<String>,
    /// Number of parallel partitions (default: number of cores)
    #[arg(long)]
    partitions: Option<usize>,
    /// DataFusion setting as key=value; may be repeated
    #[arg(long = "set")]
    settings: Vec<String>,
    /// Run plain DataFusion, without VayuDB's join optimizations
    #[arg(long)]
    plain: bool,
    /// Declare that a table's files are sorted by a column, as table=column; may be repeated
    #[arg(long = "sorted")]
    sorted: Vec<String>,
}

impl EngineArgs {
    fn config(&self) -> Result<engine::EngineConfig> {
        let settings = self
            .settings
            .iter()
            .map(|kv| {
                kv.split_once('=')
                    .map(|(k, v)| (k.trim().to_string(), v.trim().to_string()))
                    .ok_or_else(|| anyhow!("--set expects key=value, got {kv}"))
            })
            .collect::<Result<_>>()?;
        Ok(engine::EngineConfig {
            memory_limit: self
                .memory_limit
                .as_deref()
                .map(engine::parse_size)
                .transpose()?,
            target_partitions: self.partitions,
            settings,
            plain: self.plain,
            sorted_by: self
                .sorted
                .iter()
                .map(|kv| {
                    kv.split_once('=')
                        .map(|(t, c)| (t.trim().to_lowercase(), c.trim().to_string()))
                        .ok_or_else(|| anyhow!("--sorted expects table=column, got {kv}"))
                })
                .collect::<Result<_>>()?,
        })
    }

    /// The same options as command-line arguments, to pass on to child processes.
    fn to_args(&self) -> Vec<String> {
        let mut args = vec!["--data".into(), self.data.display().to_string()];
        if let Some(m) = &self.memory_limit {
            args.extend(["--memory-limit".into(), m.clone()]);
        }
        if let Some(p) = self.partitions {
            args.extend(["--partitions".into(), p.to_string()]);
        }
        for s in &self.settings {
            args.extend(["--set".into(), s.clone()]);
        }
        if self.plain {
            args.push("--plain".into());
        }
        for s in &self.sorted {
            args.extend(["--sorted".into(), s.clone()]);
        }
        args
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    match Cli::parse().command {
        Cmd::Gen {
            sf,
            out,
            files,
            tables,
        } => datagen::generate(sf, &out, files, &tables)?,

        Cmd::Sql {
            query,
            analyze,
            engine,
        } => {
            let ctx = engine::create_context(&engine.config()?, &engine.data).await?;
            let sql = if analyze {
                format!("EXPLAIN ANALYZE {query}")
            } else {
                query
            };
            let start = Instant::now();
            let batches = ctx.sql(&sql).await?.collect().await?;
            let elapsed = start.elapsed();
            println!("{}", pretty_format_batches(&batches)?);
            let rows: usize = batches.iter().map(|b| b.num_rows()).sum();
            println!("({rows} rows, {:.1} ms)", elapsed.as_secs_f64() * 1000.0);
        }

        Cmd::Bench {
            queries,
            runs,
            only,
            json,
            engine,
        } => {
            let files = bench::query_files(&queries, only.as_deref())?;
            let reports = bench::run_all(&files, runs, &engine.to_args())?;
            if let Some(path) = json {
                std::fs::write(&path, serde_json::to_string_pretty(&reports)?)?;
                println!("wrote {}", path.display());
            }
        }

        Cmd::RunQuery { file, runs, engine } => {
            let ctx = engine::create_context(&engine.config()?, &engine.data).await?;
            let sql = std::fs::read_to_string(&file)?;
            let name = file.file_stem().unwrap().to_string_lossy().to_string();
            let report = bench::run_query(&ctx, &name, &sql, runs).await?;
            println!("{}", serde_json::to_string(&report)?);
        }
    }
    Ok(())
}
