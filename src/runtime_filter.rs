//! Adaptive runtime filters for hash joins.
//!
//! DataFusion already builds a runtime ("dynamic") filter for every hash join: once
//! the build side is in memory, the probe-side scan receives the build keys' min/max
//! range plus a lookup into the join's hash table. By default, though, the Parquet
//! scan only uses that filter to skip whole files and row groups by their min/max
//! statistics. It does not check rows against the hash table while decoding, because
//! that check is pure overhead when nearly every row matches.
//!
//! That trade-off depends on the query. In `j3_selective_orders`, 1.3% of lineitem
//! rows match, and checking rows during the scan saves decoding the other 98.7%. In
//! `j1_count`, every row matches, and checking rows during the scan costs 40% more.
//!
//! This rule decides per join. It estimates the fraction of the build side's base
//! table that survives the build side's filters. For the usual join of a foreign key
//! to a primary key, that is also roughly the fraction of probe rows that will match.
//! Only when the fraction is small enough does it turn on row-level filtering
//! (Parquet "filter pushdown") for that join's probe-side scan. StarRocks makes a
//! similar decision when it drops runtime filters that are not selective.

use std::collections::HashSet;
use std::sync::Arc;

use datafusion::common::Result;
use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::datasource::physical_plan::FileScanConfigBuilder;
use datafusion::datasource::physical_plan::ParquetSource;
use datafusion::datasource::source::DataSourceExec;
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::aggregates::AggregateExec;
use datafusion::physical_plan::joins::HashJoinExec;
use datafusion::physical_plan::statistics::{StatisticsArgs, StatisticsContext};

/// Physical optimizer rule; see the module documentation.
#[derive(Debug)]
pub struct AdaptiveRuntimeFilter {
    /// Turn on row-level filtering when at most this fraction of the build side's
    /// base table is expected to survive its filters.
    pub max_selectivity: f64,
    /// Print each decision to stderr.
    pub verbose: bool,
}

impl Default for AdaptiveRuntimeFilter {
    fn default() -> Self {
        Self {
            max_selectivity: 0.5,
            verbose: std::env::var_os("VAYU_DEBUG").is_some(),
        }
    }
}

/// Estimated output rows of a plan node, if DataFusion can estimate them.
fn estimated_rows(plan: &Arc<dyn ExecutionPlan>) -> Option<usize> {
    let stats = StatisticsContext::new()
        .compute_arc(plan, &StatisticsArgs::new())
        .ok()?;
    stats.num_rows.get_value().copied()
}

/// Follow a chain of single-input operators down to a Parquet scan. Stops (returns
/// None) at anything that combines or regroups rows, such as another join or an
/// aggregate, since the scan below those is not a plain source of this join's rows.
fn single_table_scan(plan: &Arc<dyn ExecutionPlan>) -> Option<Arc<dyn ExecutionPlan>> {
    let mut node = Arc::clone(plan);
    loop {
        if let Some(ds) = node.downcast_ref::<DataSourceExec>() {
            return ds
                .downcast_to_file_source::<ParquetSource>()
                .map(|_| node.clone());
        }
        if node.downcast_ref::<AggregateExec>().is_some()
            || node.downcast_ref::<HashJoinExec>().is_some()
        {
            return None;
        }
        let children = node.children();
        if children.len() != 1 {
            return None;
        }
        node = Arc::clone(children[0]);
    }
}

fn enable_row_filtering(scan: &DataSourceExec) -> Option<Arc<dyn ExecutionPlan>> {
    let (config, parquet) = scan.downcast_to_file_source::<ParquetSource>()?;
    if parquet.table_parquet_options().global.pushdown_filters {
        return None; // already on
    }
    let source = parquet.clone().with_pushdown_filters(true);
    let config = FileScanConfigBuilder::from(config.clone())
        .with_source(Arc::new(source))
        .build();
    Some(Arc::new(DataSourceExec::new(Arc::new(config))))
}

impl PhysicalOptimizerRule for AdaptiveRuntimeFilter {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        if !config.optimizer.enable_join_dynamic_filter_pushdown
            || !config.optimizer.enable_dynamic_filter_pushdown
            || config.execution.parquet.pushdown_filters
        {
            return Ok(plan);
        }

        // Pass 1: find the probe-side scans of joins whose runtime filter is selective.
        let mut targets: HashSet<*const ()> = HashSet::new();
        plan.apply(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>() {
                let decision = (|| {
                    let build_scan = single_table_scan(join.left()).ok_or("build side is not a single-table scan")?;
                    let probe_scan = single_table_scan(join.right()).ok_or("probe side is not a single-table scan")?;
                    let base = estimated_rows(&build_scan).ok_or("no row count for the build table")? as f64;
                    let kept = estimated_rows(join.left()).ok_or("no row estimate for the build side")? as f64;
                    if base <= 0.0 {
                        return Err("build table is empty");
                    }
                    Ok((probe_scan, kept / base))
                })();
                if self.verbose
                    && let Err(reason) = &decision {
                        eprintln!("[vayudb] hash join skipped: {reason}");
                    }
                let decision = decision.ok();
                if let Some((probe_scan, selectivity)) = decision {
                    let on = selectivity <= self.max_selectivity;
                    if self.verbose {
                        let keys: Vec<String> = join.on().iter().map(|(l, r)| format!("{l} = {r}")).collect();
                        eprintln!(
                            "[vayudb] hash join on {}: build side keeps ~{:.1}% of its table -> row-level runtime filter {}",
                            keys.join(", "),
                            selectivity * 100.0,
                            if on { "ON" } else { "off" }
                        );
                    }
                    if on {
                        targets.insert(Arc::as_ptr(&probe_scan) as *const ());
                    }
                }
            }
            Ok(datafusion::common::tree_node::TreeNodeRecursion::Continue)
        })?;
        if targets.is_empty() {
            return Ok(plan);
        }

        // Pass 2: rebuild those scans with row-level filtering turned on.
        plan.transform_up(|node| {
            if targets.contains(&(Arc::as_ptr(&node) as *const ()))
                && let Some(ds) = node.downcast_ref::<DataSourceExec>()
                && let Some(new_scan) = enable_row_filtering(ds)
            {
                return Ok(Transformed::yes(new_scan));
            }
            Ok(Transformed::no(node))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "vayudb_adaptive_runtime_filter"
    }

    fn schema_check(&self) -> bool {
        true
    }
}
