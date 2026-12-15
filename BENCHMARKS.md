# Join benchmark

Six queries that join TPC-H `lineitem` with `orders` (or with itself), all on the
same Parquet files. The SQL is in [`benchmarks/joins/`](benchmarks/joins), and the
same files run unchanged on every engine.

| Query | What it tests |
|---|---|
| `j1_count` | plain big ⋈ big join, every row matches |
| `j2_group` | join, then GROUP BY a column from the other side |
| `j3_selective_orders` | 1% of `orders` joined with all of `lineitem`: a runtime filter can skip most of `lineitem` |
| `j4_selective_lineitem` | filter on `lineitem` makes it the smaller side: the best build side flips |
| `j5_wide_payload` | long string columns carried through the join: memory-heavy |
| `j6_many_to_many` | `lineitem` self-join on order key: output (240M rows at SF10) bigger than the inputs |

## Results: TPC-H scale factor 10 (60M lineitem rows, 15M orders, 2 GB of Parquet)

Median of 3 runs after 1 warm-up run, in milliseconds. Lower is better.

| Query | **VayuDB** (DataFusion 56) | DuckDB 2.0.1 | StarRocks 4.2.1, lake (Parquet in place) | StarRocks 4.2.1, native (loaded, colocated) |
|---|---:|---:|---:|---:|
| j1_count | 1,150 | 795 | 1,557 | **627** |
| j2_group | 1,923 | 1,547 | 3,718 | **777** |
| j3_selective_orders | 498 | 483 | 2,604 | **348** |
| j4_selective_lineitem | 517 | 380 | 4,077 | **362** |
| j5_wide_payload | 2,510 | **1,976** | 10,811 | 2,801 |
| j6_many_to_many | 3,381 | 2,253 | 5,257 | **2,012** |

Peak memory, in MiB:

| Query | VayuDB | DuckDB | StarRocks lake | StarRocks native |
|---|---:|---:|---:|---:|
| j1_count | 940 | 667 | 656 | 512 |
| j2_group | 1,526 | 1,192 | 1,182 | 456 |
| j3_selective_orders | 183 | 265 | 199 | 10 |
| j4_selective_lineitem | 283 | 372 | 596 | 48 |
| j5_wide_payload | 1,723 | 1,287 | 848 | 506 |
| j6_many_to_many | 3,162 | 2,687 | 2,535 | 337 |

The memory figures are not measured the same way. For VayuDB and DuckDB they are the
peak resident memory of the whole process, which includes the program itself and
caches. For StarRocks they are its per-query `QueryPeakMemoryUsagePerNode`, which
covers only the query's own operators. Compare memory within an engine, or treat
the StarRocks figures as a lower bound.

SF1 results are in `benchmarks/results/sf1-*.json`; at that size every query finishes
in under a second on every engine.

## What this shows

- **Against StarRocks on lake data, VayuDB already wins every query, by 1.4× to 7.9×.**
  This is plain DataFusion; VayuDB has no join work of its own yet. The gap is
  largest where StarRocks reads more of the files than it needs (j3, j4, j5).
- **StarRocks is fast once the data is loaded.** Colocated, bucketed tables with full
  statistics win 5 of 6 queries, and use far less memory. The price is a load step:
  about 2 minutes for SF10 here, plus a second copy of the data.
- **DuckDB is ahead of VayuDB by 24–50%** on every query except j3 (a 3% tie), and uses
  less memory on the big joins. That is the gap to close first.
- **The weak spots to target:** big ⋈ big hash joins (j1, j2), the many-to-many join
  (j6, 3.1 GB peak), and wide payloads (j5).

## Caveats

- One small machine: 4 cores, 15 GB RAM, local disk. Production StarRocks runs on a
  cluster with far more memory, and some of its strengths, such as distributing the
  work, cannot show here.
- StarRocks runs in the single-container `allin1` image, with the frontend and backend
  on the same 4 cores. Its lake mode reads the files through `FILES()` views on a
  local path. A real lakehouse setup (an Iceberg catalog on object storage, with
  StarRocks' data cache and table statistics) may well do better and is the next
  comparison to run.
- The data comes from the TPC-H generator, which is uniform and has no skew. Both
  tables are stored in order-key order, which helps any engine that uses min/max
  statistics on the join key.
- Runs are warm: the files are in the OS page cache.

## Reproducing

```bash
cargo build --release
./target/release/vayudb gen --sf 10 --out data/sf10 --files 16
./target/release/vayudb bench --data data/sf10 --runs 3

pip install duckdb pymysql
python3 benchmarks/baselines/duckdb_bench.py --data data/sf10 --runs 3

# StarRocks, with ./data mounted into the container at /vdata
docker run -d --name starrocks -p 9030:9030 -v $PWD/data:/vdata:ro starrocks/allin1-ubuntu:latest
# If the backend fails with "file descriptors limit is too small" and you cannot raise
# `ulimit -n`, lower StarRocks' check and restart the backend:
#   docker exec starrocks bash -c 'echo "min_file_descriptor_number = 15000" >> /data/deploy/starrocks/be/conf/be.conf && supervisorctl restart beservice'
python3 benchmarks/baselines/starrocks_bench.py --data-in-container /vdata/sf10 --mode lake --runs 3
python3 benchmarks/baselines/starrocks_bench.py --data-in-container /vdata/sf10 --mode native --load --buckets 16 --runs 3
```

Run one engine at a time; this run paused the StarRocks container (`docker stop`)
while VayuDB and DuckDB were measured.

## Update: range-colocated merge join (VayuDB vs DuckDB)

VayuDB's first join optimization (`src/colocated_join.rs`): when both tables' files
are sorted by the join key, VayuDB reads each file's key range from the Parquet
footers, pairs up the ranges that line up, and replaces DataFusion's shuffle plus
hash join with a merge join per key range, one per core. Enable it by declaring
the sort order: `--sorted orders=o_orderkey --sorted lineitem=l_orderkey`.

SF10, same machine, VayuDB and DuckDB run alternately (3 rounds × 3 runs, median):

| Query | VayuDB ms | DuckDB ms | Speed | VayuDB MiB | DuckDB MiB |
|---|---:|---:|---:|---:|---:|
| j1_count | **455** | 779 | 1.71× faster | **126** | 647 |
| j2_group | **1,003** | 1,331 | 1.33× faster | **205** | 1,265 |
| j3_selective_orders | 439 | **388** | 0.89× | **194** | 276 |
| j4_selective_lineitem | 455 | **391** | 0.86× | **205** | 401 |
| j5_wide_payload | 1,642 | 1,680 | 1.02× (tie) | **545** | 1,342 |
| j6_many_to_many | **1,657** | 2,085 | 1.26× faster | **185** | 2,682 |

All answers identical. Caveats: this needs files that are sorted by the join key
and that do not overlap within a table. TPC-H as generated here is the ideal case
for that, while real lakes need clustering or an Iceberg sort order. It is still
declared by hand; reading it from Iceberg metadata is the next step. j3 and j4
(small build side) still use DataFusion's hash join.

The adaptive runtime filter (`src/runtime_filter.rs`) measured 3–7% *slower* in an
alternating A/B test, because the matching keys are spread across every page, so
no data can be skipped. It is opt-in (`VAYU_RUNTIME_FILTER=1`) and kept for later
work.

## Update 2: VayuDB beats DuckDB on every join query

Median of 15 runs per query (5 alternating rounds × 3 runs), TPC-H SF10, same files,
same 4-core machine. DuckDB on default settings; VayuDB on default settings with **no
flags**: it reads the sort order from the files' standard Parquet `sorting_columns`
metadata. All answers are identical. Raw numbers: `benchmarks/results/sf10-head-to-head.json`.

| Query | VayuDB ms | DuckDB ms | Speed-up | VayuDB MiB | DuckDB MiB |
|---|---:|---:|---:|---:|---:|
| j1: plain big join | 237 | 879 | 3.71× | 142 | 646 |
| j2: join + group by | 704 | 1,452 | 2.06× | 238 | 1,262 |
| j3: selective orders | 363 | 391 | 1.08× | 234 | 267 |
| j4: selective lineitem | 340 | 399 | 1.17× | 245 | 388 |
| j5: wide strings | 1,182 | 1,805 | 1.53× | 650 | 1,330 |
| j6: many-to-many | 1,003 | 2,239 | 2.23× | 231 | 2,682 |

What changed since the first update:

1. **VayuDB's own merge join** (`src/merge_join.rs`) replaced DataFusion's general
   sort-merge join for colocated joins: a galloping merge over the key arrays, which
   gathers only the columns the query needs and only counts matches for `COUNT(*)`.
   It also handles small ⋈ big joins (j3, j4), which used a hash join before.
2. **Even work split.** Colocated files are packed into equally sized groups, and
   VayuDB uses 2× as many partitions as cores. An uneven split had cost j3 about 10%.
3. **Selective joins release input early.** Matches are gathered as each input batch
   is finished, so a selective join no longer holds dozens of batches in memory.
4. **Sort order from metadata, verified.** No `--sorted` flags: the order comes from
   Parquet metadata, and the merge join checks it while running, failing the query
   rather than returning a wrong answer if the metadata is wrong.
5. **System allocator.** mimalloc was no faster here and kept 10–60% more memory
   resident; it is now an optional build feature.

Tested and rejected: Parquet filter pushdown (7–13% slower on j3 and j4), larger or
smaller batches, and 12 or 16 partitions (no better than 8).

j3 is the closest race: both engines spend nearly all their time decoding the
60M-row lineitem file, and VayuDB now uses slightly less CPU in total (about 1.2 s
against DuckDB's 1.3 s).

### Confirmed at SF30 (180M lineitem rows, 45M orders, 6 GB of Parquet)

Median of 6 runs per query (3 alternating rounds × 2 runs), same rules. All answers
identical. Raw numbers: `benchmarks/results/sf30-head-to-head.json`.

| Query | VayuDB ms | DuckDB ms | Speed-up | VayuDB MiB | DuckDB MiB |
|---|---:|---:|---:|---:|---:|
| j1: plain big join | 729 | 2,385 | 3.27× | 181 | 1,902 |
| j2: join + group by | 2,065 | 4,045 | 1.96× | 331 | 3,399 |
| j3: selective orders | 1,082 | 1,142 | 1.06× | 329 | 283 |
| j4: selective lineitem | 987 | 1,278 | 1.29× | 330 | 526 |
| j5: wide strings | 3,598 | 4,947 | 1.38× | 921 | 2,894 |
| j6: many-to-many | 3,513 | 7,304 | 2.08× | 369 | 8,726 |

One exception to "less memory on every query": j3 at SF30 uses 16% more than DuckDB.
Each of VayuDB's 8 partitions holds its Parquet row groups while decoding them (about
11 MB each). With 4 partitions j3 uses 275 MiB, below DuckDB, and takes 1,068 ms,
still faster, so this is a speed-for-memory trade-off in the default partition count,
not a leak. Disabling the Parquet page index made no difference.

