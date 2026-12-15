# VayuDB roadmap

## The goal

1. **Phase 1: beat DuckDB on every join benchmark query.**
2. **Phase 2: beat StarRocks on joins**, including against StarRocks on its own loaded,
   colocated tables, the hardest case for VayuDB.

### What counts as a win

- Same files, same machine, other engines on their **default settings**.
- Alternating head-to-head runs (see [CONTRIBUTING.md](CONTRIBUTING.md)), median time.
- At TPC-H scale factor 10, then confirmed at a larger size (SF30 or more).
- **No hand-tuning per query.** Today the merge join needs `--sorted` flags; a full win
  requires VayuDB to detect the layout itself (task 6).
- Memory is reported for every result, and a time win must not cost more memory.

## Scoreboard (SF10, median ms)

VayuDB with the colocated merge join, against DuckDB in alternating runs. StarRocks
numbers come from an earlier separate run, so treat that column as indicative until
it is re-measured head to head.

| Query | VayuDB | DuckDB | vs DuckDB | StarRocks native | vs StarRocks |
|---|---:|---:|---|---:|---|
| j1: plain big join | 455 | 779 | ✅ 1.71× faster | 627 | likely ahead |
| j2: join + group by | 1,003 | 1,331 | ✅ 1.33× faster | 777 | ❌ behind |
| j3: selective orders | 439 | 388 | ❌ 0.89× | 348 | ❌ behind |
| j4: selective lineitem | 455 | 391 | ❌ 0.86× | 362 | ❌ behind |
| j5: wide strings | 1,642 | 1,680 | ➖ tie | 2,801 | likely ahead |
| j6: many-to-many | 1,657 | 2,085 | ✅ 1.26× faster | 2,012 | likely ahead |

## Phase 1: beat DuckDB on all six

- [ ] **1. Faster memory allocator** (mimalloc). Small change that helps every query.
- [ ] **2. Merge join for j3 and j4.** These use a hash join with one small side, which
      the colocated rule skips today. Both sides are sorted, so try merging them too.
- [ ] **3. Batch size and parallelism tuning.** Keep only settings that help all queries.
- [ ] **4. Aggregate before joining** (j2). Pre-sum lineitem per order key while
      streaming the sorted files, so the join sees 4× fewer rows.
- [ ] **5. Benchmark under a memory limit and at SF30+.** VayuDB uses 2–14× less memory
      than DuckDB; show what that means when memory is tight.
- [ ] **6. Detect sorted data automatically**, from Parquet `sorting_columns` and file
      min/max, so no `--sorted` flags are needed.
- [ ] **7. Re-run the full head-to-head** and update this scoreboard and BENCHMARKS.md.

## Phase 2: beat StarRocks on joins

- [ ] **8. Re-measure StarRocks head to head** (lake and native) under the same rules.
- [ ] **9. Iceberg support**, reading sort order, partitioning and file statistics from
      table metadata to plan colocated joins on real lake tables.
- [ ] **10. Runtime filters that pay off.** The first attempt was 3–7% slower
      (see BENCHMARKS.md); revisit with file- and row-group-level pruning.
- [ ] **11. Memory-bounded joins** that spill gracefully, with late materialization of
      wide columns.
- [ ] **12. Learned statistics** from past queries, to choose join order and build side.

## Done

- [x] Benchmark harness, with DuckDB and StarRocks baselines
- [x] Range-colocated merge join: beats DuckDB on j1, j2 and j6
- [x] Correctness tests, CI and release workflows

## Repository settings (owner)

- [ ] Turn on branch protection for `main`, requiring CI to pass.
