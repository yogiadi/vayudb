"""Interactive shell:  python -m vayudb [--demo] [-c "SQL"]"""
import argparse
import sys

from .demo_data import load_demo
from .engine import Engine
from .errors import SQLError

HELP = """\
End statements with ';'. Commands:
  \\demo [N]          load the sample customers/orders tables (N orders, default 200000)
  \\load NAME FILE    load a CSV file (with a header row) as table NAME
  \\d [TABLE]         list tables, or describe one
  \\q                 quit
Try:  SELECT c_region, SUM(o_totalprice) AS revenue
      FROM orders JOIN customers ON o_custkey = c_custkey
      WHERE o_orderdate >= '2024-10-01'
      GROUP BY c_region ORDER BY revenue DESC;
Put EXPLAIN or EXPLAIN ANALYZE in front of a query to see its plan."""


def run(engine, text):
    try:
        print(engine.sql(text))
    except SQLError as e:
        print(f"ERROR: {e}")


def command(engine, line):
    parts = line.split()
    cmd = parts[0]
    try:
        if cmd in ("\\q", "\\quit"):
            sys.exit(0)
        elif cmd == "\\demo":
            n = int(parts[1]) if len(parts) > 1 else 200_000
            load_demo(engine, num_orders=n)
            print(f"loaded customers and orders ({n:,} orders)")
        elif cmd == "\\load" and len(parts) == 3:
            table = engine.load_csv(parts[1], parts[2])
            print(f"loaded {table.num_rows:,} rows into {table.name}")
        elif cmd == "\\d":
            run(engine, f"DESCRIBE {parts[1]}" if len(parts) > 1 else "SHOW TABLES")
        else:
            print(HELP)
    except (SQLError, OSError, ValueError) as e:
        print(f"ERROR: {e}")


def main(argv=None):
    parser = argparse.ArgumentParser(prog="vayudb")
    parser.add_argument("--demo", action="store_true", help="load the sample tables first")
    parser.add_argument("-c", dest="command", help="run one statement and exit")
    args = parser.parse_args(argv)

    engine = Engine()
    if args.demo:
        load_demo(engine)
    if args.command:
        run(engine, args.command)
        return

    try:
        import readline  # noqa: F401  (line editing and history, where available)
    except ImportError:
        pass
    print("VayuDB — a tiny StarRocks-style analytical engine. Type \\help for help.")
    buffer = []
    while True:
        try:
            line = input("vayudb> " if not buffer else "   ...> ")
        except EOFError:
            print()
            break
        except KeyboardInterrupt:
            print()
            buffer = []
            continue
        if not buffer and line.strip().startswith("\\"):
            command(engine, line.strip())
            continue
        buffer.append(line)
        if line.rstrip().endswith(";"):
            run(engine, "\n".join(buffer))
            buffer = []


if __name__ == "__main__":
    main()
