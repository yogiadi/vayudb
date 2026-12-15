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
