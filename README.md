# VayuDB

A small, readable analytical SQL engine, built to learn how engines like
[StarRocks](https://www.starrocks.io/) work. About 1,900 lines of Python + numpy, comments included.

The name comes from Vayu, the Vedic god of the wind, the swiftest of the gods.

```
$ python3 -m vayudb --demo
vayudb> EXPLAIN ANALYZE
   ...> SELECT c_region, SUM(o_totalprice) AS revenue
   ...> FROM orders JOIN customers ON o_custkey = c_custkey
   ...> WHERE o_orderdate >= '2024-10-01' AND c_segment = 'MACHINERY'
   ...> GROUP BY c_region ORDER BY revenue DESC LIMIT 3;

TopN  [__out1 DESC; limit 3]
└─ Project  [__out0 := __g0, __out1 := __a0]
   └─ HashAggregate  [group by: __g0 := customers.c_region; aggs: __a0 := SUM(orders.o_totalprice)]
      └─ HashJoin  [orders.o_custkey = customers.c_custkey; probe = first child, build = second child]
         ├─ Scan orders  [columns: o_custkey, o_orderdate, o_totalprice; predicate: (orders.o_orderdate >= '2024-10-01')]
         │     » rows=25,303  segments read=4/25, pruned=21
         └─ Scan customers  [columns: c_custkey, c_region, c_segment; predicate: (customers.c_segment = 'MACHINERY')]
               » rows=947  segments read=1/1, pruned=0
```
(The real output also has a `» rows / time` line under every operator.)

That plan shows most of the ideas in this repo: the WHERE clause was pushed into
the scans, only 3 of 6 order columns were read, zone maps skipped 21 of 25 segments,
the smaller table became the hash-join build side, and `ORDER BY ... LIMIT` became a TopN.

## Running it

Needs Python 3.9+ and numpy (`pip install numpy`).

```bash
python3 -m vayudb --demo                       # shell with sample data loaded
python3 -m vayudb --demo -c "SHOW TABLES"      # run one statement
python3 -m pytest tests                           # tests (results are checked against SQLite)
```

In the shell: `\demo [N]` loads N sample orders, `\load NAME file.csv` loads a CSV,
`\d [table]` lists or describes tables, `\q` quits.

From Python:

```python
from vayudb import Engine
e = Engine()
e.create_table("events", [("ts", "DATE"), ("user_id", "INT"), ("ms", "DOUBLE")], sort_key=["ts"])
e.insert("events", {"ts": ["2024-01-01", "2024-01-02"], "user_id": [1, 2], "ms": [12.5, 30.0]})
print(e.sql("SELECT user_id, AVG(ms) FROM events GROUP BY user_id"))
```

## Supported SQL

`SELECT [DISTINCT] ... FROM t1 [JOIN t2 ON ... | , t2] WHERE ... GROUP BY ... HAVING ... ORDER BY ... LIMIT n`,
`EXPLAIN [ANALYZE]`, `CREATE TABLE t (...) [ORDER BY (cols)]`, `INSERT INTO t VALUES ...`,
`SHOW TABLES`, `DESCRIBE t`.

Expressions: `+ - * / %`, comparisons, `AND / OR / NOT`, `IN (...)`, `LIKE`, `BETWEEN`,
aggregates `COUNT(*) / COUNT([DISTINCT] x) / SUM / AVG / MIN / MAX`, scalar functions
`ABS ROUND UPPER LOWER LENGTH SUBSTR`. Types: `INT`, `DOUBLE`, `STRING` (`DATE` is stored
as an ISO string). GROUP BY and ORDER BY accept select aliases and positions (`ORDER BY 2`).

Not supported, deliberately: NULLs, outer joins, subqueries, UNION, window functions,
UPDATE/DELETE, persistence (everything lives in memory).

## How a query flows (and where StarRocks does the same thing)

| Step | File | In StarRocks |
|---|---|---|
| Tokenize and parse SQL into an AST | `sql.py` | FE parser |
| Bind names, push predicates down, choose join order and build sides, prune columns, plan aggregation | `planner.py` | FE analyzer + optimizer (cost-based, using statistics) |
| Run a tree of operators that pass column batches (`Chunk`) | `operators.py`, `chunk.py` | BE vectorized pipeline engine |
| Evaluate expressions a whole column at a time | `expr.py` | BE vectorized expression evaluation |
| Columnar segments with per-column min/max zone maps, sorted by a sort key | `storage.py` | Tablet → rowset → segment, zone map index, sort key |

Key ideas, with where to read about them in the code:

- **Columnar storage and vectorized execution** (`chunk.py`, `expr.py`): data moves as
  batches of 4096 rows stored column by column. `o_totalprice > 100` is one numpy
  comparison over the whole batch, not 4096 interpreted comparisons.
- **Zone maps** (`storage.py`, `ScanOp`): each segment records each column's min and max.
  The orders table is sorted by date, so a date-range query skips most segments.
- **Predicate pushdown and column pruning** (`build_join_tree`): filters run inside
  the scans, before any data reaches a join, and scans read only the columns used.
- **Hash join** (`HashJoinOp`): build a hash table on the smaller side, then stream the
  larger side through it. The planner picks the build side from row estimates.
- **Vectorized aggregation** (`HashAggregateOp`, `util.factorize`): map group keys to
  dense integer codes, then each aggregate is a single `bincount`.
- **TopN and early termination** (`TopNOp`, `LimitOp`): `ORDER BY x LIMIT 10` keeps only
  10 candidate rows, and a bare `LIMIT` stops the scan after the first segment.
- **Query profile** (`EXPLAIN ANALYZE`): every operator counts its rows and the time it
  spent, like a StarRocks query profile.

## Ideas for what to build next

Roughly in order of difficulty. Each one is a real StarRocks feature.

1. **Dictionary encoding for strings.** On 1M rows, `GROUP BY o_status` takes ~400 ms
   because `np.unique` sorts Python strings. Store low-cardinality strings as integer
   codes plus a dictionary, and group on the codes. (StarRocks calls this the
   low-cardinality optimization.)
2. **A vectorized hash join.** The probe loop is per-row Python (~1 s for 1M rows).
   Replace it with `np.searchsorted` over sorted build keys, or factorize both sides together.
3. **Runtime filters.** After the build phase, send the min/max (or a Bloom filter) of
   the build keys to the probe-side scan so that it skips segments and rows.
4. **NULL support.** Give each column a null bitmap, and implement three-valued logic in `expr.py`.
5. **LEFT/semi/anti joins, and `IN (subquery)` rewritten as a semi join.**
6. **Statistics and a cost-based join order.** Collect row counts and distinct counts per
   column, and use them in place of the `0.3` selectivity guess in `estimated_rows`.
7. **Parallelism.** Split scans by segment, run them on a thread pool (numpy releases the
   GIL), and add two-phase aggregation: local pre-aggregation, then a merge.
8. **Persistence.** Write segments to disk (one file per column, e.g. `.npy`), with a
   footer that holds the zone maps.
9. **Push-based pipelines.** Cut the plan at pipeline breakers (aggregate, sort, join
   build) and drive each pipeline with a scheduler, the way the StarRocks pipeline engine does.
