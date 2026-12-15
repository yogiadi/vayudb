//! A merge join for two inputs that are already sorted by one integer key.
//!
//! DataFusion's `SortMergeJoinExec` is general: any key types, all join types,
//! buffered output builders. VayuDB's colocated joins only need the common case:
//! an inner join on one `Int64`/`Int32` key, with both inputs sorted ascending,
//! nulls last. That case is a tight loop over two key slices:
//!
//! * gaps are skipped with a galloping search, so a very selective side (a few
//!   thousand keys against millions) costs almost nothing to merge;
//! * matching rows are recorded as row indices, and output columns are gathered
//!   with one `take` per needed column, only for columns that the query uses;
//! * when no output column is needed (`COUNT(*)`), only the matches are counted.
//!
//! An optional join filter (non-equi condition) is evaluated on the matched pairs.

use std::fmt;
use std::sync::Arc;

use datafusion::arrow::array::{
    Array, ArrayRef, AsArray, RecordBatch, RecordBatchOptions, UInt32Array,
};
use datafusion::arrow::buffer::ScalarBuffer;
use datafusion::arrow::compute::{cast, concat_batches, filter_record_batch, interleave, take};
use datafusion::arrow::datatypes::{DataType, Int64Type, SchemaRef};
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::{JoinSide, Result, exec_err, internal_err};
use datafusion::execution::TaskContext;
use datafusion::physical_expr::{EquivalenceProperties, Partitioning, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{
    Boundedness, ChildrenPropertiesMode, EmissionType, ExecutionPlanProperties,
    ReplaceChildrenOptions, apply_expression_roots,
};
use datafusion::physical_plan::joins::utils::JoinFilter;
use datafusion::physical_plan::metrics::{BaselineMetrics, ExecutionPlanMetricsSet, MetricsSet};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{
    DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, SendableRecordBatchStream,
};
use futures::StreamExt;

/// Inner merge join of two inputs partitioned the same way and sorted by one key.
#[derive(Debug)]
pub struct MergeJoinExec {
    left: Arc<dyn ExecutionPlan>,
    right: Arc<dyn ExecutionPlan>,
    left_key: usize,
    right_key: usize,
    filter: Option<JoinFilter>,
    /// Output columns, as indices into `left ++ right`.
    projection: Vec<usize>,
    schema: SchemaRef,
    cache: Arc<PlanProperties>,
    metrics: ExecutionPlanMetricsSet,
}

impl MergeJoinExec {
    /// `schema` must be the schema of `left ++ right` after `projection`.
    pub fn try_new(
        left: Arc<dyn ExecutionPlan>,
        right: Arc<dyn ExecutionPlan>,
        left_key: usize,
        right_key: usize,
        filter: Option<JoinFilter>,
        projection: Option<Vec<usize>>,
        schema: SchemaRef,
    ) -> Result<Self> {
        let nl = left.schema().fields().len();
        let nr = right.schema().fields().len();
        let projection = projection.unwrap_or_else(|| (0..nl + nr).collect());
        if projection.len() != schema.fields().len() {
            return internal_err!("MergeJoinExec: projection does not match output schema");
        }
        let partitions = left.output_partitioning().partition_count();
        if right.output_partitioning().partition_count() != partitions {
            return internal_err!("MergeJoinExec: inputs have different partition counts");
        }
        for (plan, key) in [(&left, left_key), (&right, right_key)] {
            let dt = plan.schema().field(key).data_type().clone();
            if !matches!(dt, DataType::Int64 | DataType::Int32) {
                return internal_err!("MergeJoinExec: unsupported key type {dt}");
            }
        }
        let cache = Arc::new(PlanProperties::new(
            EquivalenceProperties::new(Arc::clone(&schema)),
            Partitioning::UnknownPartitioning(partitions),
            EmissionType::Incremental,
            Boundedness::Bounded,
        ));
        Ok(Self {
            left,
            right,
            left_key,
            right_key,
            filter,
            projection,
            schema,
            cache,
            metrics: ExecutionPlanMetricsSet::new(),
        })
    }
}

impl DisplayAs for MergeJoinExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        let l = self.left.schema();
        let r = self.right.schema();
        write!(
            f,
            "VayuMergeJoinExec: on=[({}, {})]",
            l.field(self.left_key).name(),
            r.field(self.right_key).name()
        )?;
        if let Some(filter) = &self.filter {
            write!(f, ", filter={}", filter.expression())?;
        }
        Ok(())
    }
}

impl ExecutionPlan for MergeJoinExec {
    fn name(&self) -> &'static str {
        "VayuMergeJoinExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.cache
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.left, &self.right]
    }

    fn apply_expressions(
        &self,
        f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        match &self.filter {
            Some(filter) => apply_expression_roots([filter.expression()], f),
            None => Ok(TreeNodeRecursion::Continue),
        }
    }

    fn benefits_from_input_partitioning(&self) -> Vec<bool> {
        vec![false, false]
    }

    fn replace_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
        _options: ReplaceChildrenOptions,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        let [left, right]: [Arc<dyn ExecutionPlan>; 2] = match children.try_into() {
            Ok(c) => c,
            Err(_) => return internal_err!("MergeJoinExec needs two children"),
        };
        Ok(Arc::new(Self::try_new(
            left,
            right,
            self.left_key,
            self.right_key,
            self.filter.clone(),
            Some(self.projection.clone()),
            Arc::clone(&self.schema),
        )?))
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        self.replace_children(
            children,
            ReplaceChildrenOptions::new(ChildrenPropertiesMode::Recompute),
        )
    }

    fn metrics(&self) -> Option<MetricsSet> {
        Some(self.metrics.clone_inner())
    }

    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let left = self.left.execute(partition, Arc::clone(&context))?;
        let right = self.right.execute(partition, Arc::clone(&context))?;
        let nl = self.left.schema().fields().len();

        // Which input columns does the output (or the filter) need?
        let mut left_cols = vec![];
        let mut right_cols = vec![];
        for &i in &self.projection {
            if i < nl {
                left_cols.push(i);
            } else {
                right_cols.push(i - nl);
            }
        }
        if let Some(filter) = &self.filter {
            for c in filter.column_indices() {
                match c.side {
                    JoinSide::Left => left_cols.push(c.index),
                    _ => right_cols.push(c.index),
                }
            }
        }

        let state = JoinState {
            left: Side::new(left, self.left_key, !left_cols.is_empty()),
            right: Side::new(right, self.right_key, !right_cols.is_empty()),
            pending: 0,
            finished: false,
            batch_size: context.session_config().batch_size(),
            nl,
            projection: self.projection.clone(),
            filter: self.filter.clone(),
            schema: Arc::clone(&self.schema),
            metrics: BaselineMetrics::new(&self.metrics, partition),
            stash: vec![],
            stash_rows: 0,
        };
        let stream = futures::stream::try_unfold(state, |mut s| async move {
            let out = s.next_batch().await?;
            Ok(out.map(|b| (b, s)))
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            Arc::clone(&self.schema),
            stream,
        )))
    }
}

/// One input of the join: its current batch and the batches still referenced by
/// matches that have not been output yet.
struct Side {
    stream: SendableRecordBatchStream,
    key_col: usize,
    /// Record matched row indices? False when no column of this side is needed.
    track: bool,
    /// Batches referenced by pending matches; the last one is the current batch.
    pool: Vec<RecordBatch>,
    /// Current batch's keys (shares the batch's buffer, no copy).
    keys: ScalarBuffer<i64>,
    /// Current batch: number of non-null keys (nulls sort last and never match).
    len: usize,
    pos: usize,
    done: bool,
    /// Last key of the previous batch, to verify the input really is sorted.
    last_key: Option<i64>,
    rows: Vec<u32>,
    batches: Vec<u32>,
}

impl Side {
    fn new(stream: SendableRecordBatchStream, key_col: usize, track: bool) -> Self {
        Self {
            stream,
            key_col,
            track,
            pool: vec![],
            keys: ScalarBuffer::from(Vec::<i64>::new()),
            len: 0,
            pos: 0,
            done: false,
            last_key: None,
            rows: vec![],
            batches: vec![],
        }
    }

    /// Make sure the current batch has unread rows, loading batches as needed.
    /// Returns false at the end of the input.
    async fn ensure(&mut self) -> Result<bool> {
        while self.pos >= self.len {
            if self.done {
                return Ok(false);
            }
            match self.stream.next().await {
                None => {
                    self.done = true;
                    return Ok(false);
                }
                Some(batch) => self.load(batch?)?,
            }
        }
        Ok(true)
    }

    fn load(&mut self, batch: RecordBatch) -> Result<()> {
        let col = batch.column(self.key_col);
        let col = match col.data_type() {
            DataType::Int64 => Arc::clone(col),
            _ => cast(col, &DataType::Int64)?,
        };
        let keys = col.as_primitive::<Int64Type>();
        self.len = if keys.null_count() == 0 {
            keys.len()
        } else {
            (0..keys.len())
                .find(|&i| keys.is_null(i))
                .unwrap_or(keys.len())
        };
        self.keys = keys.values().slice(0, self.len);
        // The sort order comes from metadata that a writer may get wrong. Check it,
        // so a mislabeled file fails loudly instead of giving a wrong answer.
        // (A branch-free fold, so the compiler can vectorize it.)
        let in_batch = self
            .keys
            .iter()
            .zip(self.keys.iter().skip(1))
            .fold(true, |ok, (a, b)| ok & (a <= b));
        let sorted = in_batch
            && match (self.last_key, self.keys.first()) {
                (Some(last), Some(&first)) => last <= first,
                _ => true,
            };
        if !sorted {
            return exec_err!(
                "VayuMergeJoinExec: input is not sorted by its join key, although its \
                 metadata says so; rerun with plain DataFusion (--plain)"
            );
        }
        if let Some(&last) = self.keys.last() {
            self.last_key = Some(last);
        }
        self.pos = 0;
        self.pool.push(batch);
        Ok(())
    }

    /// Drop batches that no pending match refers to.
    fn trim(&mut self) {
        if self.pool.len() > 1 {
            self.pool.drain(..self.pool.len() - 1);
        }
    }

    fn current(&self) -> u32 {
        (self.pool.len() - 1) as u32
    }

    /// Take all rows with key `k` starting at `pos`, following into later batches.
    async fn take_run(&mut self, k: i64) -> Result<Vec<(u32, u32)>> {
        let mut out = vec![];
        loop {
            let end = run_end(&self.keys, self.pos, self.len, k);
            let b = self.current();
            out.extend((self.pos..end).map(|i| (b, i as u32)));
            self.pos = end;
            if end < self.len || !self.ensure().await? || self.keys[self.pos] != k {
                return Ok(out);
            }
        }
    }

    /// Gather column `col` for the recorded matches.
    fn gather(&self, col: usize) -> Result<ArrayRef> {
        let first = self.batches.first().copied().unwrap_or(0);
        if self.batches.iter().all(|&b| b == first) {
            let indices = UInt32Array::from(self.rows.clone());
            let source = match self.pool.get(first as usize) {
                Some(batch) => batch.column(col),
                None => return internal_err!("MergeJoinExec: empty batch pool"),
            };
            Ok(take(source.as_ref(), &indices, None)?)
        } else {
            let arrays: Vec<&dyn Array> =
                self.pool.iter().map(|b| b.column(col).as_ref()).collect();
            let indices: Vec<(usize, usize)> = self
                .batches
                .iter()
                .zip(&self.rows)
                .map(|(&b, &r)| (b as usize, r as usize))
                .collect();
            Ok(interleave(&arrays, &indices)?)
        }
    }
}

/// First index in `keys[lo..hi]` whose key is >= `target`, given `keys[lo] < target`.
#[inline]
fn gallop(keys: &[i64], lo: usize, hi: usize, target: i64) -> usize {
    let mut prev = lo;
    let mut step = 1;
    let mut i = lo + 1;
    while i < hi && keys[i] < target {
        prev = i;
        i = lo + step * 2;
        step *= 2;
    }
    let end = i.min(hi);
    prev + 1 + keys[prev + 1..end].partition_point(|&x| x < target)
}

/// End (exclusive) of the run of key `k` that starts at `lo`.
#[inline]
fn run_end(keys: &[i64], lo: usize, hi: usize, k: i64) -> usize {
    let mut e = lo;
    while e < hi && keys[e] == k {
        e += 1;
    }
    e
}

struct JoinState {
    left: Side,
    right: Side,
    /// Matches recorded but not yet output.
    pending: usize,
    finished: bool,
    batch_size: usize,
    nl: usize,
    projection: Vec<usize>,
    filter: Option<JoinFilter>,
    schema: SchemaRef,
    metrics: BaselineMetrics,
    /// Small gathered batches waiting to be output together.
    stash: Vec<RecordBatch>,
    stash_rows: usize,
}

enum Stop {
    /// A side's current batch is used up, or enough matches are pending.
    Continue,
    /// A run of equal keys reaches the end of a batch and may continue in the next.
    Straddle(i64),
}

impl JoinState {
    async fn next_batch(&mut self) -> Result<Option<RecordBatch>> {
        loop {
            if self.pending >= self.batch_size {
                let batch = self.flush()?;
                return self.emit(Some(batch)).map(Some);
            }
            if self.finished {
                let last = if self.pending > 0 {
                    Some(self.flush()?)
                } else {
                    None
                };
                if last.is_none() && self.stash.is_empty() {
                    return Ok(None);
                }
                return self.emit(last).map(Some);
            }
            if self.pending == 0 {
                self.left.trim();
                self.right.trim();
            }
            // Before moving on to a new batch, gather the pending matches, so the
            // old batch can be released and gathering can use a plain `take`. A
            // selective join produces few rows per batch: stash them and output
            // them together.
            let needs_new = self.left.pos >= self.left.len || self.right.pos >= self.right.len;
            if needs_new && self.pending > 0 {
                let batch = self.flush()?;
                self.stash_rows += batch.num_rows();
                self.stash.push(batch);
                if self.stash_rows >= self.batch_size {
                    return self.emit(None).map(Some);
                }
            }
            if !self.left.ensure().await? || !self.right.ensure().await? {
                self.finished = true;
                continue;
            }
            if let Stop::Straddle(k) = self.merge_current() {
                let lrun = self.left.take_run(k).await?;
                let rrun = self.right.take_run(k).await?;
                for &(lb, l) in &lrun {
                    for &(rb, r) in &rrun {
                        self.push(lb, l, rb, r);
                    }
                }
            }
        }
    }

    /// Output the stashed batches, followed by `last`, as one batch.
    fn emit(&mut self, last: Option<RecordBatch>) -> Result<RecordBatch> {
        let out = if self.stash.is_empty() {
            match last {
                Some(batch) => batch,
                None => return internal_err!("MergeJoinExec: nothing to emit"),
            }
        } else {
            self.stash.extend(last);
            let rows = self.stash.iter().map(|b| b.num_rows()).sum();
            let out = if self.schema.fields().is_empty() {
                RecordBatch::try_new_with_options(
                    Arc::clone(&self.schema),
                    vec![],
                    &RecordBatchOptions::new().with_row_count(Some(rows)),
                )?
            } else {
                concat_batches(&self.schema, &self.stash)?
            };
            self.stash.clear();
            self.stash_rows = 0;
            out
        };
        self.metrics.record_output(out.num_rows());
        Ok(out)
    }

    #[inline]
    fn push(&mut self, lb: u32, l: u32, rb: u32, r: u32) {
        self.pending += 1;
        if self.left.track {
            self.left.batches.push(lb);
            self.left.rows.push(l);
        }
        if self.right.track {
            self.right.batches.push(rb);
            self.right.rows.push(r);
        }
    }

    /// Merge the two current batches until one runs out or enough matches are pending.
    fn merge_current(&mut self) -> Stop {
        let (mut li, mut ri) = (self.left.pos, self.right.pos);
        let (ln, rn) = (self.left.len, self.right.len);
        let (lb, rb) = (self.left.current(), self.right.current());
        let mut stop = Stop::Continue;
        while li < ln && ri < rn {
            let a = self.left.keys[li];
            let b = self.right.keys[ri];
            if a < b {
                li = gallop(&self.left.keys, li, ln, b);
            } else if a > b {
                ri = gallop(&self.right.keys, ri, rn, a);
            } else {
                let le = run_end(&self.left.keys, li, ln, a);
                let re = run_end(&self.right.keys, ri, rn, a);
                if le == ln || re == rn {
                    stop = Stop::Straddle(a);
                    break;
                }
                if !self.left.track && !self.right.track {
                    self.pending += (le - li) * (re - ri);
                } else {
                    for l in li..le {
                        for r in ri..re {
                            self.push(lb, l as u32, rb, r as u32);
                        }
                    }
                }
                li = le;
                ri = re;
                if self.pending >= self.batch_size {
                    break;
                }
            }
        }
        self.left.pos = li;
        self.right.pos = ri;
        stop
    }

    fn side_column(&self, side: JoinSide, col: usize) -> Result<ArrayRef> {
        match side {
            JoinSide::Left => self.left.gather(col),
            _ => self.right.gather(col),
        }
    }

    fn flush(&mut self) -> Result<RecordBatch> {
        let n = self.pending;
        let options = RecordBatchOptions::new().with_row_count(Some(n));
        let mask = match &self.filter {
            Some(filter) => {
                let columns = filter
                    .column_indices()
                    .iter()
                    .map(|c| self.side_column(c.side, c.index))
                    .collect::<Result<Vec<_>>>()?;
                let batch = RecordBatch::try_new_with_options(
                    Arc::clone(filter.schema()),
                    columns,
                    &options,
                )?;
                let mask = filter.expression().evaluate(&batch)?.into_array(n)?;
                Some(mask.as_boolean().clone())
            }
            None => None,
        };
        let columns = self
            .projection
            .iter()
            .map(|&i| {
                if i < self.nl {
                    self.left.gather(i)
                } else {
                    self.right.gather(i - self.nl)
                }
            })
            .collect::<Result<Vec<_>>>()?;
        let mut out =
            RecordBatch::try_new_with_options(Arc::clone(&self.schema), columns, &options)?;
        if let Some(mask) = mask {
            out = filter_record_batch(&out, &mask)?;
        }
        self.pending = 0;
        for side in [&mut self.left, &mut self.right] {
            side.rows.clear();
            side.batches.clear();
            side.trim();
        }
        Ok(out)
    }
}

#[cfg(test)]
mod tests {
    use super::gallop;

    #[test]
    fn gallop_finds_first_not_less() {
        let keys = [1, 2, 3, 5, 8, 13, 21, 34, 55, 89];
        for target in 2..100 {
            let expected = keys.partition_point(|&x| x < target);
            assert_eq!(
                gallop(&keys, 0, keys.len(), target),
                expected,
                "target {target}"
            );
        }
        assert_eq!(gallop(&keys, 2, 6, 100), 6);
    }
}
