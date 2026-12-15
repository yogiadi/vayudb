"""Run the join benchmark on DuckDB over the same Parquet files.

Usage: python3 benchmarks/baselines/duckdb_bench.py --data data/sf1 [--runs 3] [--json out.json]

As in `vayudb bench`, each query runs in its own process: one warm-up run, then
`--runs` measured runs. The process's peak resident memory is reported too.
"""
import argparse
import glob
import json
import os
import resource
import statistics
import subprocess
import sys
import time


def child(data, query_file, runs, threads, memory_limit):
    import duckdb

    con = duckdb.connect()
    if threads:
        con.execute(f"SET threads = {threads}")
    if memory_limit:
        con.execute(f"SET memory_limit = '{memory_limit}'")
    for table in sorted(os.listdir(data)):
        files = os.path.join(os.path.abspath(data), table, "*.parquet")
        if glob.glob(files):
            con.execute(f"CREATE VIEW {table} AS SELECT * FROM read_parquet('{files}')")
    sql = open(query_file).read()
    times, rows = [], []
    for i in range(runs + 1):
        start = time.perf_counter()
        rows = con.execute(sql).fetchall()
        elapsed = (time.perf_counter() - start) * 1000
        if i > 0:
            times.append(elapsed)

    def fmt(v):
        return "NULL" if v is None else str(v)

    shown = ["|".join(fmt(v) for v in r) for r in rows[:5]] + (["..."] if len(rows) > 5 else [])
    print(json.dumps({
        "name": os.path.splitext(os.path.basename(query_file))[0],
        "times_ms": times,
        "peak_rss_mib": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024,
        "rows": len(rows),
        "result": "; ".join(shown),
    }))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--data", required=True)
    p.add_argument("--queries", default="benchmarks/joins")
    p.add_argument("--runs", type=int, default=3)
    p.add_argument("--only")
    p.add_argument("--threads", type=int)
    p.add_argument("--memory-limit")
    p.add_argument("--json")
    p.add_argument("--child", help=argparse.SUPPRESS)
    args = p.parse_args()

    if args.child:
        child(args.data, args.child, args.runs, args.threads, args.memory_limit)
        return

    import duckdb
    print(f"DuckDB {duckdb.__version__}")
    files = sorted(glob.glob(os.path.join(args.queries, "*.sql")))
    if args.only:
        files = [f for f in files if args.only in os.path.basename(f)]
    print(f"{'query':<24} {'median ms':>10} {'min ms':>10} {'peak MiB':>10} {'rows':>8}  result")
    reports = []
    for f in files:
        cmd = [sys.executable, __file__, "--data", args.data, "--runs", str(args.runs), "--child", f]
        if args.threads:
            cmd += ["--threads", str(args.threads)]
        if args.memory_limit:
            cmd += ["--memory-limit", args.memory_limit]
        out = subprocess.run(cmd, capture_output=True, text=True)
        name = os.path.splitext(os.path.basename(f))[0]
        if out.returncode != 0:
            print(f"{name:<24} FAILED: {out.stderr.strip().splitlines()[-1] if out.stderr.strip() else 'unknown'}")
            continue
        r = json.loads(out.stdout)
        print(f"{r['name']:<24} {statistics.median(r['times_ms']):>10.1f} {min(r['times_ms']):>10.1f} "
              f"{r['peak_rss_mib']:>10.0f} {r['rows']:>8}  {r['result']}")
        reports.append(r)
    if args.json:
        with open(args.json, "w") as fh:
            json.dump(reports, fh, indent=2)
        print(f"wrote {args.json}")


if __name__ == "__main__":
    main()
