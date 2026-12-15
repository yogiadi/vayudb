//! Range-colocated merge join: join two tables that are already laid out by the join
//! key, without a shuffle and without a hash table.
//!
//! Lake tables are often written in key order, so each file covers a narrow range of
//! the key, and the files of two related tables line up. In TPC-H, for example,
//! `orders` file 3 and `lineitem` file 3 hold the same order keys. DataFusion
//! cannot see that. For a big ⋈ big join it rehashes both inputs into partitions
//! and builds a large hash table on one side.
//!
//! This rule reads each file's min/max key from the Parquet footers and groups the
//! files of both sides into key ranges that do not overlap. It then replaces the
//! hash join with a sort-merge join that runs one key range per partition. Each
//! partition merges two sorted streams, which takes little memory, and the
//! partitions run in parallel. It is the lake equivalent of StarRocks' colocate
//! join, with no load step.
//!
//! Requirements (otherwise the plan is left alone):
//! * an inner equi-join on one integer column per side, with the hash join in
//!   `Partitioned` mode (big ⋈ big);
//! * each side is a single Parquet table declared sorted by its join key (`--sorted`);
//! * within each side, the files' key ranges do not overlap.

use std::collections::BTreeMap;
use std::fs::File;
use std::sync::Arc;

use datafusion::common::config::ConfigOptions;
use datafusion::common::tree_node::{Transformed, TreeNode};
use datafusion::common::{JoinType, Result, ScalarValue, SplitPoint};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::parquet::file::reader::{FileReader, SerializedFileReader};
use datafusion::parquet::file::statistics::Statistics as ParquetStats;
use datafusion::physical_expr::expressions::Column;
use datafusion::physical_expr::{Partitioning, RangePartitioning};
use datafusion::physical_optimizer::PhysicalOptimizerRule;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion::physical_plan::execution_plan::{ChildrenPropertiesMode, ReplaceChildrenOptions};
use datafusion::physical_plan::filter::FilterExec;
use datafusion::physical_plan::joins::{HashJoinExec, PartitionMode};

use crate::merge_join::MergeJoinExec;
use datafusion::physical_plan::projection::ProjectionExec;
use datafusion::physical_plan::repartition::RepartitionExec;

#[derive(Debug, Default)]
pub struct ColocatedMergeJoin {
    pub verbose: bool,
}

impl ColocatedMergeJoin {
    pub fn new() -> Self {
        Self {
            verbose: std::env::var_os("VAYU_DEBUG").is_some(),
        }
    }
}

/// One side of the join: the scan plus the order-preserving operators above it.
struct Side {
    scan: Arc<dyn ExecutionPlan>,
    /// Filters and projections between the join and the scan, top first.
    wrappers: Vec<Arc<dyn ExecutionPlan>>,
}

/// Walk down from a join input, skipping shuffles and collecting filters/projections.
/// The files of both join sides that cover one key range.
type FilePair = (Vec<PartitionedFile>, Vec<PartitionedFile>);

fn find_side(plan: &Arc<dyn ExecutionPlan>) -> Option<Side> {
    let mut wrappers = Vec::new();
    let mut node = Arc::clone(plan);
    loop {
        if node.downcast_ref::<DataSourceExec>().is_some() {
            return Some(Side {
                scan: node,
                wrappers,
            });
        }
        let is_shuffle = node.downcast_ref::<RepartitionExec>().is_some()
            || node.downcast_ref::<CoalescePartitionsExec>().is_some();
        let keeps_order = node.downcast_ref::<FilterExec>().is_some()
            || node.downcast_ref::<ProjectionExec>().is_some();
        if !is_shuffle && !keeps_order {
            return None;
        }
        if keeps_order {
            wrappers.push(Arc::clone(&node));
        }
        let children = node.children();
        if children.len() != 1 {
            return None;
        }
        node = Arc::clone(children[0]);
    }
}

/// Name of the column a join key refers to, if the key is a plain column.
fn key_index(expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>) -> Option<usize> {
    expr.downcast_ref::<Column>().map(|c| c.index())
}

fn key_name(expr: &Arc<dyn datafusion::physical_plan::PhysicalExpr>) -> Option<String> {
    expr.downcast_ref::<Column>().map(|c| c.name().to_string())
}

/// Min and max of an integer column across a Parquet file, from its footer.
fn file_key_range(path: &str, column: &str) -> Option<(i64, i64)> {
    let reader = SerializedFileReader::new(File::open(path).ok()?).ok()?;
    let meta = reader.metadata();
    let index = meta
        .file_metadata()
        .schema_descr()
        .columns()
        .iter()
        .position(|c| c.name() == column)?;
    let mut range: Option<(i64, i64)> = None;
    for rg in meta.row_groups() {
        let (lo, hi) = match rg.column(index).statistics()? {
            ParquetStats::Int64(s) => (*s.min_opt()?, *s.max_opt()?),
            ParquetStats::Int32(s) => (*s.min_opt()? as i64, *s.max_opt()? as i64),
            _ => return None,
        };
        range = Some(match range {
            None => (lo, hi),
            Some((a, b)) => (a.min(lo), b.max(hi)),
        });
    }
    range
}

/// The scan's whole files (DataFusion may have split them into byte ranges) with
/// their key ranges, sorted by min key. None if any range is unknown or ranges overlap.
fn files_with_ranges(
    scan: &DataSourceExec,
    column: &str,
) -> Option<Vec<(PartitionedFile, i64, i64, u64)>> {
    let (config, _) = scan.downcast_to_file_source::<ParquetSource>()?;
    let mut by_path: BTreeMap<String, PartitionedFile> = BTreeMap::new();
    for group in &config.file_groups {
        for file in group.files() {
            let mut whole = file.clone();
            whole.range = None;
            by_path
                .entry(file.object_meta.location.to_string())
                .or_insert(whole);
        }
    }
    let mut files = Vec::new();
    for (path, file) in by_path {
        let (lo, hi) = file_key_range(&format!("/{path}"), column)?;
        let size = file.object_meta.size;
        files.push((file, lo, hi, size));
    }
    files.sort_by_key(|f| f.1);
    let disjoint = files.windows(2).all(|w| w[0].2 < w[1].1);
    disjoint.then_some(files)
}

/// Is this scan declared sorted (ascending) by `column` first?
fn sorted_by(scan: &DataSourceExec, column: &str) -> bool {
    let Some((config, _)) = scan.downcast_to_file_source::<ParquetSource>() else {
        return false;
    };
    config.output_ordering.iter().any(|ordering| {
        let first = ordering.first();
        first
            .expr
            .downcast_ref::<Column>()
            .is_some_and(|c| c.name() == column)
            && !first.options.descending
    })
}

/// Split both sides' files into at most `target` key ranges that do not overlap.
fn colocate(
    left: Vec<(PartitionedFile, i64, i64, u64)>,
    right: Vec<(PartitionedFile, i64, i64, u64)>,
    target: usize,
) -> (Vec<FilePair>, Vec<i64>) {
    // 1. Connected components of overlapping key ranges, across both sides.
    let mut all: Vec<(i64, i64, u64, bool, PartitionedFile)> = left
        .into_iter()
        .map(|(f, lo, hi, s)| (lo, hi, s, true, f))
        .chain(
            right
                .into_iter()
                .map(|(f, lo, hi, s)| (lo, hi, s, false, f)),
        )
        .collect();
    all.sort_by_key(|x| (x.0, x.1));
    let mut components: Vec<(Vec<PartitionedFile>, Vec<PartitionedFile>, u64, i64)> = Vec::new();
    let mut current_hi = i64::MIN;
    for (lo, hi, size, is_left, file) in all {
        if components.is_empty() || lo > current_hi {
            components.push((Vec::new(), Vec::new(), 0, lo));
        }
        let c = components.last_mut().unwrap();
        if is_left {
            c.0.push(file)
        } else {
            c.1.push(file)
        }
        c.2 += size;
        current_hi = current_hi.max(hi);
    }
    // 2. Pack consecutive components into at most `target` groups, minimizing the
    //    largest group: the slowest partition sets the query's wall time.
    let sizes: Vec<u64> = components.iter().map(|c| c.2.max(1)).collect();
    let cap = min_capacity(&sizes, target.max(1));
    let mut groups: Vec<(Vec<PartitionedFile>, Vec<PartitionedFile>)> = Vec::new();
    let mut group_min_keys = Vec::new();
    let mut size_in_group = u64::MAX;
    for ((l, r, _, min_key), size) in components.into_iter().zip(sizes) {
        if size_in_group.saturating_add(size) > cap {
            groups.push((Vec::new(), Vec::new()));
            group_min_keys.push(min_key);
            size_in_group = 0;
        }
        let g = groups.last_mut().unwrap();
        g.0.extend(l);
        g.1.extend(r);
        size_in_group += size;
    }
    // Partition i > 0 starts at its smallest key: those are the range split points.
    let split_points = group_min_keys.into_iter().skip(1).collect();
    (groups, split_points)
}

/// Smallest capacity such that `sizes`, cut into consecutive groups of at most that
/// total, need no more than `groups` groups (binary search over the capacity).
fn min_capacity(sizes: &[u64], groups: usize) -> u64 {
    let count = |cap: u64| {
        let (mut n, mut acc) = (0, u64::MAX);
        for &s in sizes {
            if acc.saturating_add(s) > cap {
                n += 1;
                acc = 0;
            }
            acc += s;
        }
        n
    };
    let (mut lo, mut hi) = (
        sizes.iter().copied().max().unwrap_or(1),
        sizes.iter().sum::<u64>().max(1),
    );
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if count(mid) <= groups {
            hi = mid;
        } else {
            lo = mid + 1;
        }
    }
    lo
}

/// Rebuild a scan with one file group per key range, then re-apply its wrappers.
fn rebuild_side(
    side: &Side,
    groups: Vec<Vec<PartitionedFile>>,
    split_points: &[i64],
) -> Result<Arc<dyn ExecutionPlan>> {
    let scan = side.scan.downcast_ref::<DataSourceExec>().expect("checked");
    let (config, _) = scan
        .downcast_to_file_source::<ParquetSource>()
        .expect("checked");
    let ordering = config
        .output_ordering
        .first()
        .cloned()
        .expect("checked by sorted_by");
    let config = FileScanConfigBuilder::from(config.clone())
        .with_file_groups(groups.into_iter().map(FileGroup::new).collect())
        .build();
    // Declare what we built: partition i holds the key range [split[i-1], split[i]).
    // Both sides use the same split points, so equal keys meet in the same partition.
    let splits = split_points
        .iter()
        .map(|k| SplitPoint::new(vec![ScalarValue::Int64(Some(*k))]))
        .collect();
    let partitioning = Partitioning::Range(RangePartitioning::try_new(ordering, splits)?);
    let mut plan: Arc<dyn ExecutionPlan> =
        Arc::new(DataSourceExec::new(Arc::new(config)).with_partitioning(partitioning));
    for wrapper in side.wrappers.iter().rev() {
        // The partitioning changed, so the wrappers' properties must be recomputed.
        plan = Arc::clone(wrapper).replace_children(
            vec![plan],
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )?;
    }
    Ok(plan)
}

impl ColocatedMergeJoin {
    fn try_rewrite(
        &self,
        join: &HashJoinExec,
        target: usize,
    ) -> Result<Option<Arc<dyn ExecutionPlan>>> {
        // Partitioned (big ⋈ big) and CollectLeft (small ⋈ big) joins both qualify:
        // with both sides sorted, merging is cheaper than building and probing.
        if !matches!(
            join.partition_mode(),
            PartitionMode::Partitioned | PartitionMode::CollectLeft
        ) || *join.join_type() != JoinType::Inner
            || join.on().len() != 1
        {
            return Ok(None);
        }
        let (lk, rk) = &join.on()[0];
        let (Some(lname), Some(rname)) = (key_name(lk), key_name(rk)) else {
            return Ok(None);
        };
        let (Some(left), Some(right)) = (find_side(join.left()), find_side(join.right())) else {
            return Ok(None);
        };
        let lscan = left.scan.downcast_ref::<DataSourceExec>().expect("found");
        let rscan = right.scan.downcast_ref::<DataSourceExec>().expect("found");
        if !sorted_by(lscan, &lname) || !sorted_by(rscan, &rname) {
            if self.verbose {
                eprintln!(
                    "[vayudb] colocated join skipped: inputs not declared sorted by {lname} / {rname}"
                );
            }
            return Ok(None);
        }
        let (Some(lfiles), Some(rfiles)) = (
            files_with_ranges(lscan, &lname),
            files_with_ranges(rscan, &rname),
        ) else {
            if self.verbose {
                eprintln!(
                    "[vayudb] colocated join skipped: missing or overlapping file key ranges"
                );
            }
            return Ok(None);
        };
        let (groups, split_points) = colocate(lfiles, rfiles, target);
        if self.verbose {
            eprintln!(
                "[vayudb] colocated merge join on {lname} = {rname}: {} key-range partitions",
                groups.len()
            );
        }
        let (lgroups, rgroups): (Vec<_>, Vec<_>) = groups.into_iter().unzip();
        let new_left = rebuild_side(&left, lgroups, &split_points)?;
        let new_right = rebuild_side(&right, rgroups, &split_points)?;
        let (Some(lidx), Some(ridx)) = (key_index(lk), key_index(rk)) else {
            return Ok(None);
        };
        let out = MergeJoinExec::try_new(
            new_left,
            new_right,
            lidx,
            ridx,
            join.filter().cloned(),
            join.projection
                .as_ref()
                .map(|p| p.iter().copied().collect()),
            join.schema(),
        )?;
        let out: Arc<dyn ExecutionPlan> = Arc::new(out);
        Ok(Some(out))
    }
}

impl PhysicalOptimizerRule for ColocatedMergeJoin {
    fn optimize(
        &self,
        plan: Arc<dyn ExecutionPlan>,
        config: &ConfigOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let target = config.execution.target_partitions;
        plan.transform_up(|node| {
            if let Some(join) = node.downcast_ref::<HashJoinExec>()
                && let Some(new_plan) = self.try_rewrite(join, target)?
            {
                return Ok(Transformed::yes(new_plan));
            }
            Ok(Transformed::no(node))
        })
        .map(|t| t.data)
    }

    fn name(&self) -> &str {
        "vayudb_colocated_merge_join"
    }

    fn schema_check(&self) -> bool {
        true
    }
}

#[cfg(test)]
mod tests {
    use super::min_capacity;

    #[test]
    fn even_sizes_split_evenly() {
        // 16 nearly equal pairs into 8 groups: 2 per group, never 3.
        let sizes: Vec<u64> = (0..16).map(|i| 100 + (i % 3)).collect();
        let cap = min_capacity(&sizes, 8);
        assert!((200..300).contains(&cap), "cap {cap}");
    }

    #[test]
    fn capacity_fits_the_largest_item() {
        assert_eq!(min_capacity(&[5, 50, 5], 8), 50);
        assert_eq!(min_capacity(&[10, 10, 10, 10], 1), 40);
    }
}
