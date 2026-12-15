# VayuDB

[![CI](https://github.com/yogiadi/vayudb/actions/workflows/ci.yml/badge.svg)](https://github.com/yogiadi/vayudb/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

A join-focused analytical query engine for data that lives in a lake, built in Rust
on [Apache DataFusion](https://datafusion.apache.org/).

The name comes from Vayu, the Vedic god of the wind, the swiftest of the gods.

## The goal

Most analytical data now sits in open formats, such as Parquet and Iceberg on S3,
so that many engines can share one copy. Engines like StarRocks are fastest after
the data is loaded into their own storage, where they control the layout (bucketing,
colocation, statistics). On data they don't own, joins between two big tables get
slower and more memory-hungry.

VayuDB aims to be the engine that **joins data it doesn't own, quickly and within a
memory budget**: two large tables, read in place, with no load step.
DataFusion supplies SQL, planning and Arrow-based execution. VayuDB's own work goes
into joins:

1. **Runtime filters:** use the build side's keys to skip files, row groups and rows
   on the probe side.
2. **Learned statistics:** remember the row counts that past queries actually
   produced, and use them to choose join order and build side when the lake has no
   good statistics.
3. **Memory-bounded hash joins:** partitioned joins that spill to disk gracefully
   instead of failing, and carry wide columns through the join only when needed
   (late materialization).
4. **Iceberg-aware planning:** use Iceberg's per-file metadata (row counts,
   min/max, partitioning, sort order) to plan joins and avoid shuffles.

## Where it stands

This is milestone 1: the engine runs SQL on Parquet through DataFusion, and the
join benchmark is set up against DuckDB and StarRocks. At TPC-H scale factor 10 on
one 4-core machine, before any VayuDB join work:

| Median ms | VayuDB | DuckDB | StarRocks, lake | StarRocks, native |
|---|---:|---:|---:|---:|
| big ⋈ big join (j1) | 1,150 | 795 | 1,557 | 627 |
| selective join (j3) | 498 | 483 | 2,604 | 348 |
| many-to-many (j6) | 3,381 | 2,253 | 5,257 | 2,012 |

Full results, caveats and how to reproduce them are in [BENCHMARKS.md](BENCHMARKS.md).
In short: VayuDB already beats StarRocks on lake data on every query. DuckDB is
24–50% ahead of VayuDB on most queries, and StarRocks is fastest on its own loaded tables.

## Usage

```bash
cargo build --release

# Generate TPC-H data as Parquet (one directory per table)
./target/release/vayudb gen --sf 1 --out data/sf1

# Run SQL; every sub-directory of --data becomes a table
./target/release/vayudb sql --data data/sf1 \
  "SELECT o_orderpriority, COUNT(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey GROUP BY 1"

# See the plan with per-operator metrics
./target/release/vayudb sql --data data/sf1 --analyze "SELECT COUNT(*) FROM lineitem JOIN orders ON l_orderkey = o_orderkey"

# Run the join benchmark (time and peak memory per query)
./target/release/vayudb bench --data data/sf1

# Options for sql and bench: --memory-limit 2g, --partitions N, --set datafusion.<key>=<value>
```

## Repository layout

```
src/engine.rs       session setup and table registration (where join optimizations will plug in)
src/datagen.rs      TPC-H → Parquet generator
src/bench.rs        benchmark runner: one process per query, measures time and peak memory
benchmarks/joins/   the join queries (plain SQL, shared by all engines)
benchmarks/baselines/  DuckDB and StarRocks runners
benchmarks/results/    raw results as JSON
prototype/          the original Python prototype: a from-scratch engine, for learning
```

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under [Apache-2.0](LICENSE).
