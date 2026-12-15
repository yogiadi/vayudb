"""Correctness tests. Most queries run on both VayuDB and SQLite over the same data,
and the two results must agree."""
import math
import sqlite3
import unittest

from vayudb import Engine, SQLError
from vayudb.demo_data import generate
from vayudb.operators import ScanOp

DATA = generate(num_orders=30_000, num_customers=800, seed=7)


def _sqlite():
    db = sqlite3.connect(":memory:")
    for name, (schema, columns, _) in DATA.items():
        types = {"INT": "INTEGER", "DOUBLE": "REAL"}
        db.execute(f"CREATE TABLE {name} ({', '.join(f'{c} {types.get(t, 'TEXT')}' for c, t in schema)})")
        cols = [c for c, _ in schema]
        rows = zip(*([v.item() if hasattr(v, 'item') else v for v in columns[c]] for c in cols))
        db.executemany(f"INSERT INTO {name} VALUES ({', '.join('?' * len(cols))})", rows)
    return db


def _engine():
    engine = Engine()
    for name, (schema, columns, sort_key) in DATA.items():
        engine.create_table(name, schema, sort_key=sort_key)
        engine.insert(name, columns)
    return engine


def _same(a, b):
    if isinstance(a, float) or isinstance(b, float):
        return a is not None and b is not None and math.isclose(a, b, rel_tol=1e-9, abs_tol=1e-6)
    return a == b


def _sort_key(row):
    return [(v is None, round(v, 4) if isinstance(v, float) else v) for v in row]


# Results compared as multisets (row order ignored).
UNORDERED = [
    "SELECT COUNT(*) FROM orders",
    "SELECT o_status, COUNT(*), SUM(o_quantity), AVG(o_totalprice), MIN(o_orderdate), "
    "MAX(o_totalprice), MIN(o_quantity) FROM orders GROUP BY o_status",
    "SELECT c_region, SUM(o_totalprice) AS revenue FROM orders JOIN customers ON o_custkey = c_custkey "
    "WHERE o_orderdate >= '2024-01-01' AND o_orderdate < '2024-04-01' GROUP BY c_region",
    "SELECT c.c_name, o.o_totalprice FROM customers c JOIN orders o ON c.c_custkey = o.o_custkey "
    "WHERE o.o_totalprice > 1200 AND c.c_segment = 'MACHINERY'",
    "SELECT c_region, c_segment, COUNT(*) FROM orders, customers WHERE o_custkey = c_custkey "
    "AND c_region IN ('ASIA', 'EUROPE') GROUP BY c_region, c_segment HAVING COUNT(*) > 1000",
    "SELECT DISTINCT c_region, c_segment FROM customers",
    "SELECT SUBSTR(o_orderdate, 1, 7) AS month, COUNT(DISTINCT o_custkey) FROM orders GROUP BY month",
    "SELECT o_orderkey, o_totalprice * o_quantity AS gross FROM orders "
    "WHERE o_orderdate BETWEEN '2023-03-01' AND '2023-03-05' AND NOT o_status = 'F'",
    "SELECT c_name FROM customers WHERE c_name LIKE 'Customer#00001%' AND c_region NOT IN ('ASIA')",
    "SELECT COUNT(*), SUM(o_quantity), MAX(o_orderdate) FROM orders WHERE o_totalprice < 0",
    "SELECT UPPER(LOWER(c_region)), LENGTH(c_name), ABS(-c_custkey) FROM customers WHERE c_custkey <= 20",
    "SELECT o_status, SUM(o_totalprice) / COUNT(*) + 1 FROM orders GROUP BY 1",
    "SELECT a.c_custkey, b.c_custkey FROM customers a JOIN customers b "
    "ON a.c_region = b.c_region AND a.c_segment = b.c_segment WHERE a.c_custkey < 30 AND b.c_custkey < 60",
    # Three-way join whose FROM order forces the planner to reorder (o connects c and c2).
    "SELECT c.c_region, c2.c_segment, COUNT(*) FROM customers c, customers c2, orders o "
    "WHERE o.o_custkey = c.c_custkey AND o.o_quantity = c2.c_custkey GROUP BY c.c_region, c2.c_segment",
    "SELECT o_custkey, COUNT(*) AS n FROM orders WHERE o_status = 'P' OR o_quantity > 48 "
    "GROUP BY o_custkey HAVING COUNT(*) >= 6 AND MAX(o_totalprice) > 500",
    "SELECT * FROM customers WHERE c_custkey % 97 = 0",
]

# Order matters (sort keys are unique, so there are no ties).
ORDERED = [
    "SELECT o_orderkey, o_totalprice FROM orders ORDER BY o_totalprice DESC, o_orderkey LIMIT 10",
    "SELECT c_region, COUNT(*) AS n FROM customers GROUP BY c_region ORDER BY n DESC, c_region",
    "SELECT o_orderkey FROM orders ORDER BY o_quantity * o_totalprice DESC, o_orderkey LIMIT 7",
    "SELECT c_custkey, c_name FROM customers WHERE c_region = 'ASIA' ORDER BY c_name DESC",
    "SELECT o_orderdate, SUM(o_quantity) FROM orders GROUP BY o_orderdate ORDER BY 2 DESC, 1 LIMIT 5",
    "SELECT DISTINCT c_segment FROM customers ORDER BY c_segment",
]


class AgainstSQLite(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine, cls.db = _engine(), _sqlite()

    def check(self, query, ordered):
        ours = [tuple(r) for r in self.engine.sql(query).rows]
        theirs = self.db.execute(query).fetchall()
        if not ordered:
            ours, theirs = sorted(ours, key=_sort_key), sorted(theirs, key=_sort_key)
        self.assertEqual(len(ours), len(theirs), query)
        for a, b in zip(ours, theirs):
            self.assertTrue(len(a) == len(b) and all(map(_same, a, b)), f"{query}\n{a} != {b}")

    def test_unordered(self):
        for q in UNORDERED:
            with self.subTest(q=q):
                self.check(q, ordered=False)

    def test_ordered(self):
        for q in ORDERED:
            with self.subTest(q=q):
                self.check(q, ordered=True)


def _scans(op):
    found = [op] if isinstance(op, ScanOp) else []
    for c in op.children:
        found += _scans(c)
    return found


class Optimizations(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.engine = _engine()

    def test_zone_map_pruning(self):
        result = self.engine.sql("SELECT COUNT(*) FROM orders WHERE o_orderdate >= '2024-12-01'")
        scan = _scans(result.plan)[0]
        self.assertGreater(scan.stats["pruned"], 0)
        self.assertLess(scan.stats["segments"] - scan.stats["pruned"], len(scan.table.segments))

    def test_limit_stops_scan_early(self):
        result = self.engine.sql("SELECT * FROM orders LIMIT 5")
        self.assertEqual(len(result.rows), 5)
        self.assertEqual(_scans(result.plan)[0].stats["segments"], 1)

    def test_predicate_pushdown_and_column_pruning(self):
        plan = "\n".join(self.engine.sql(
            "EXPLAIN SELECT c_name FROM orders JOIN customers ON o_custkey = c_custkey "
            "WHERE c_region = 'ASIA' AND o_quantity > 10").plan.explain())
        self.assertIn("predicate: (customers.c_region = 'ASIA')", plan)
        self.assertIn("predicate: (orders.o_quantity > 10)", plan)
        self.assertIn("columns: o_custkey, o_quantity;", plan)  # o_orderdate etc. are never read
        self.assertNotIn("Filter", plan)

    def test_build_side_is_smaller_table(self):
        result = self.engine.sql("SELECT COUNT(*) FROM orders JOIN customers ON o_custkey = c_custkey")
        join = result.plan.children[0].children[0]
        self.assertEqual(join.children[1].table.name, "customers")
        self.assertEqual(result.rows, [(30_000,)])


class DDLAndErrors(unittest.TestCase):
    def test_create_insert_select(self):
        e = Engine()
        e.sql("CREATE TABLE t (id INT, name VARCHAR(10), score DOUBLE) ORDER BY (id)")
        e.sql("INSERT INTO t VALUES (2, 'b', 1.5), (1, 'a', -2), (3, 'it''s', 0.25)")
        e.sql("INSERT INTO t (score, id, name) VALUES (9, 4, 'd')")
        rows = e.sql("SELECT id, name, score * 2 FROM t ORDER BY id").rows
        self.assertEqual(rows, [(1, "a", -4.0), (2, "b", 3.0), (3, "it's", 0.5), (4, "d", 18.0)])
        self.assertEqual(len(e.tables["t"].segments), 2)  # one per INSERT, like rowsets

    def test_errors(self):
        e = _engine()
        bad = {
            "SELECT nope FROM orders": "unknown column",
            "SELECT * FROM missing": "unknown table",
            "SELECT c_custkey FROM customers a, customers b WHERE a.c_custkey = b.c_custkey": "ambiguous",
            "SELECT o_status, o_quantity FROM orders GROUP BY o_status": "GROUP BY",
            "SELECT COUNT(*) FROM orders, customers": "cross joins",
            "SELECT * FROM orders WHERE SUM(o_quantity) > 1": "not allowed in WHERE",
            "SELECT * FROM orders LEFT JOIN customers ON o_custkey = c_custkey": "INNER",
            "SELECT o_status FROM orders WHERE o_status IS NULL": "NULL",
            "SELECT FOO(o_status) FROM orders": "unknown function",
            "SELECT o_status FROM orders WHERE": "expected an expression",
        }
        for query, fragment in bad.items():
            with self.subTest(query=query):
                with self.assertRaises(SQLError) as ctx:
                    e.sql(query)
                self.assertIn(fragment, str(ctx.exception))


if __name__ == "__main__":
    unittest.main()
