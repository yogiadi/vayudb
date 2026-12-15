//! Session setup: configuration, memory limit, and table registration.

use std::path::Path;

use anyhow::{Context, Result, bail};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{ParquetReadOptions, SessionConfig, SessionContext};

/// Knobs for one engine instance.
#[derive(Clone, Debug, Default)]
pub struct EngineConfig {
    /// Hard memory limit for query execution, in bytes. Operators that support it
    /// spill to disk instead of exceeding the limit.
    pub memory_limit: Option<usize>,
    /// Number of parallel partitions; defaults to the number of CPU cores.
    pub target_partitions: Option<usize>,
    /// Raw DataFusion settings, e.g. ("datafusion.optimizer.hash_join_single_partition_threshold", "0").
    pub settings: Vec<(String, String)>,
}

/// Build a session and register every sub-directory of `data_dir` that holds
/// Parquet files as a table named after the directory.
pub async fn create_context(cfg: &EngineConfig, data_dir: &Path) -> Result<SessionContext> {
    let mut config = SessionConfig::new();
    if let Some(p) = cfg.target_partitions {
        config = config.with_target_partitions(p);
    }
    for (key, value) in &cfg.settings {
        config
            .options_mut()
            .set(key, value)
            .with_context(|| format!("invalid setting {key}={value}"))?;
    }

    let mut runtime = RuntimeEnvBuilder::new();
    if let Some(limit) = cfg.memory_limit {
        runtime = runtime.with_memory_limit(limit, 1.0);
    }
    let ctx = SessionContext::new_with_config_rt(config, runtime.build_arc()?);

    let mut found = 0;
    let mut entries: Vec<_> = std::fs::read_dir(data_dir)
        .with_context(|| format!("cannot read data directory {}", data_dir.display()))?
        .collect::<Result<_, _>>()?;
    entries.sort_by_key(|e| e.file_name());
    for entry in entries {
        let path = entry.path();
        if !path.is_dir() {
            continue;
        }
        let has_parquet = std::fs::read_dir(&path)?
            .filter_map(Result::ok)
            .any(|f| f.path().extension().is_some_and(|ext| ext == "parquet"));
        if has_parquet {
            let name = entry.file_name().to_string_lossy().to_lowercase();
            let location = format!("{}/", path.canonicalize()?.display());
            ctx.register_parquet(&name, &location, ParquetReadOptions::default())
                .await
                .with_context(|| format!("registering table {name}"))?;
            found += 1;
        }
    }
    if found == 0 {
        bail!(
            "no tables found: {} should contain one directory of .parquet files per table \
             (create them with `vayudb gen`)",
            data_dir.display()
        );
    }
    Ok(ctx)
}

/// Parse sizes such as "512m", "4g" or "1073741824".
pub fn parse_size(text: &str) -> Result<usize> {
    let t = text.trim().to_lowercase();
    let (num, mult) = match t.chars().last() {
        Some('k') => (&t[..t.len() - 1], 1usize << 10),
        Some('m') => (&t[..t.len() - 1], 1 << 20),
        Some('g') => (&t[..t.len() - 1], 1 << 30),
        _ => (t.as_str(), 1),
    };
    let value: f64 = num.parse().with_context(|| format!("bad size: {text}"))?;
    Ok((value * mult as f64) as usize)
}
