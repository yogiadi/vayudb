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

VayuDB (default settings, no flags) against DuckDB (default settings), in alternating
runs on the same 4-core machine; details in [BENCHMARKS.md](BENCHMARKS.md). StarRocks
numbers come from an earlier separate run, so treat that column as indicative until
it is re-measured head to head.

| Query | VayuDB | DuckDB | vs DuckDB | StarRocks native | vs StarRocks |
|---|---:|---:|---|---:|---|
| j1: plain big join | 237 | 879 | ✅ 3.71× faster | 627 | likely ahead |
| j2: join + group by | 704 | 1,452 | ✅ 2.06× faster | 777 | likely ahead |
| j3: selective orders | 363 | 391 | ✅ 1.08× faster | 348 | ➖ close |
| j4: selective lineitem | 340 | 399 | ✅ 1.17× faster | 362 | likely ahead |
| j5: wide strings | 1,182 | 1,805 | ✅ 1.53× faster | 2,801 | likely ahead |
| j6: many-to-many | 1,003 | 2,239 | ✅ 2.23× faster | 2,012 | likely ahead |

VayuDB also uses less memory than DuckDB on every query (1.1–11.6× less).

## Phase 1: beat DuckDB on all six

- [x] **1. Faster memory allocator** (mimalloc). Kept, though no measurable change on its own.
- [x] **2. VayuDB's own merge join** (`src/merge_join.rs`), also used for small ⋈ big
      joins. A galloping merge over the key slices replaced DataFusion's general
      sort-merge join: 1.2–1.9× faster on every query.
- [x] **3. Parallelism.** Default to 2× cores partitions, and split colocated files
      into evenly sized groups (an uneven 7-group split was costing j3 ~10%).
      Batch size and Parquet filter pushdown were tested and left at defaults.
- [x] **3b. j3.** Zero-copy keys and gathering matches as each batch finishes cut
      j3's CPU time below DuckDB's. Still decode-bound: late materialization and
      narrower decimals are the next ideas.
- [ ] **4. Aggregate before joining** (j2). Pre-sum lineitem per order key while
      streaming the sorted files, so the join sees 4× fewer rows.
- [ ] **5. Benchmark under a memory limit and at SF30+.** VayuDB uses 2–14× less memory
      than DuckDB; show what that means when memory is tight.
- [x] **6. Detect sorted data automatically** from Parquet `sorting_columns` metadata,
      verified while the join runs. No `--sorted` flags needed.
- [x] **7. Re-run the full head-to-head** at SF10: all six queries won.
- [x] **7b. Confirm at SF30.** All six won (1.06×–3.27×), identical answers.
- [ ] **7c. j3 memory at SF30** is 16% above DuckDB's with 8 partitions (row-group
      buffers per partition). Choose the partition count from a memory budget.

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
- [x] Range-colocated merge join with VayuDB's own merge operator: beats DuckDB on all six queries at SF10
- [x] Correctness tests, CI and release workflows

## Repository settings (owner)

- [ ] Turn on branch protection for `main`, requiring CI to pass.
