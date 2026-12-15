"""Run the join benchmark on StarRocks (e.g. the starrocks/allin1-ubuntu Docker image).

Two modes:
  lake    the Parquet files are queried in place through FILES() views (no ingestion),
          which is the scenario VayuDB targets;
  native  the data is first loaded into StarRocks tables, hash-bucketed and colocated
          on the join key with statistics collected: StarRocks at its best.

Usage:
  python3 benchmarks/baselines/starrocks_bench.py --data-in-container /vdata/sf1 --mode lake
  python3 benchmarks/baselines/starrocks_bench.py --data-in-container /vdata/sf1 --mode native --load

The data directory must be visible inside the StarRocks container (mount it with
`docker run -v $PWD/data:/vdata:ro ...`). Peak memory is StarRocks' own per-query
figure from the query profile (QueryPeakMemoryUsage), not the size of the process.
"""
import argparse
import glob
import json
import os
import re
import statistics
import time

import pymysql

TABLES = ["orders", "lineitem", "customer"]
KEYS = {"orders": "o_orderkey", "lineitem": "l_orderkey", "customer": "c_custkey"}


def connect(args, db=None):
    return pymysql.connect(host=args.host, port=args.port, user="root", database=db, autocommit=True,
                           read_timeout=3600)


def files_clause(args, table):
    return f'FILES("path"="file://{args.data_in_container}/{table}/*.parquet", "format"="parquet")'


def setup(args):
    db = f"vayu_{args.mode}_{os.path.basename(args.data_in_container.rstrip('/'))}"
    con = connect(args)
    cur = con.cursor()
    if args.mode == "lake":
        cur.execute(f"CREATE DATABASE IF NOT EXISTS {db}")
        cur.execute(f"USE {db}")
        for t in TABLES:
            cur.execute(f"CREATE OR REPLACE VIEW {t} AS SELECT * FROM {files_clause(args, t)}")
    elif args.load:
        cur.execute(f"DROP DATABASE IF EXISTS {db} FORCE")
        cur.execute(f"CREATE DATABASE {db}")
        cur.execute(f"USE {db}")
        for t in TABLES:
            start = time.perf_counter()
            # Infer the schema from the files, then create a bucketed, colocated table.
            cur.execute(f"CREATE TABLE {t}_tmp AS SELECT * FROM {files_clause(args, t)} LIMIT 0")
            cur.execute(f"SHOW CREATE TABLE {t}_tmp")
            ddl = cur.fetchone()[1]
            cols = ddl[ddl.index("(") + 1: ddl.index(") ENGINE")]
            cols = re.sub(r"\s*COMMENT \"[^\"]*\"", "", cols).strip().rstrip(",")
            cur.execute(f"DROP TABLE {t}_tmp")
            # Colocation groups are global, so name the group after this database.
            colocate = f', "colocate_with" = "{db}_orderkey"' if t in ("orders", "lineitem") else ""
            cur.execute(
                f"CREATE TABLE {t} ({cols}) DUPLICATE KEY({KEYS[t]}) "
                f"DISTRIBUTED BY HASH({KEYS[t]}) BUCKETS {args.buckets} "
                f'PROPERTIES ("replication_num" = "1"{colocate})')
            cur.execute(f"INSERT INTO {t} SELECT * FROM {files_clause(args, t)}")
            cur.execute(f"ANALYZE FULL TABLE {t}")
            print(f"loaded {t} in {time.perf_counter() - start:.1f}s")
    con.close()
    return db


def peak_memory_mib(cur):
    try:
        cur.execute("SELECT last_query_id()")  # must be read before running another query
        query_id = cur.fetchone()[0]
        profile = ""
        for _ in range(10):  # the profile can take a moment to be reported
            cur.execute(f"SELECT get_query_profile('{query_id}')")
            profile = cur.fetchone()[0] or ""
            if "QueryPeakMemoryUsage" in profile:
                break
            time.sleep(0.5)
    except pymysql.MySQLError:
        return float("nan")
    m = re.search(r"QueryPeakMemoryUsage(?:PerNode)?: ([\d.]+) (B|KB|MB|GB)", profile)
    if not m:
        return float("nan")
    scale = {"B": 1 / 2**20, "KB": 1 / 2**10, "MB": 1, "GB": 2**10}[m.group(2)]
    return float(m.group(1)) * scale


def run_query(args, db, path):
    con = connect(args, db)
    cur = con.cursor()
    cur.execute("SET enable_profile = true")
    cur.execute("SET query_timeout = 3600")
    sql = open(path).read().strip().rstrip(";")
    times, peak, rows = [], 0.0, []
    for i in range(args.runs + 1):
        start = time.perf_counter()
        cur.execute(sql)
        rows = cur.fetchall()
        elapsed = (time.perf_counter() - start) * 1000
        if i > 0:
            times.append(elapsed)
            peak = max(peak, peak_memory_mib(cur))
    con.close()

    def fmt(v):
        if v is None:
            return "NULL"
        return f"{v:.2f}" if hasattr(v, "quantize") else str(v)

    shown = ["|".join(fmt(v) for v in r) for r in rows[:5]] + (["..."] if len(rows) > 5 else [])
    return {"name": os.path.splitext(os.path.basename(path))[0], "times_ms": times,
            "peak_rss_mib": peak, "rows": len(rows), "result": "; ".join(shown)}


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data-in-container", required=True, help="e.g. /vdata/sf1")
    p.add_argument("--mode", choices=["lake", "native"], default="lake")
    p.add_argument("--load", action="store_true", help="(native) (re)load the tables first")
    p.add_argument("--buckets", type=int, default=8)
    p.add_argument("--queries", default="benchmarks/joins")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--only")
    p.add_argument("--json")
    p.add_argument("--host", default="127.0.0.1")
    p.add_argument("--port", type=int, default=9030)
    args = p.parse_args()

    db = setup(args)
    con = connect(args)
    cur = con.cursor()
    cur.execute("SELECT current_version()")
    print(f"StarRocks {cur.fetchone()[0]}, mode={args.mode}, database={db}")
    con.close()

    files = sorted(glob.glob(os.path.join(args.queries, "*.sql")))
    if args.only:
        files = [f for f in files if args.only in os.path.basename(f)]
    print(f"{'query':<24} {'median ms':>10} {'min ms':>10} {'peak MiB':>10} {'rows':>8}  result")
    reports = []
    for f in files:
        name = os.path.splitext(os.path.basename(f))[0]
        try:
            r = run_query(args, db, f)
        except pymysql.MySQLError as e:
            print(f"{name:<24} FAILED: {e}")
            continue
        print(f"{r['name']:<24} {statistics.median(r['times_ms']):>10.1f} {min(r['times_ms']):>10.1f} "
              f"{r['peak_rss_mib']:>10.0f} {r['rows']:>8}  {r['result']}")
        reports.append(r)
    if args.json:
        with open(args.json, "w") as fh:
            json.dump(reports, fh, indent=2)
        print(f"wrote {args.json}")


if __name__ == "__main__":
    main()
