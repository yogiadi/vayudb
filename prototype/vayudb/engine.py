"""Engine: the public entry point. Holds the catalog and runs SQL statements."""
import csv
import time

from .errors import SQLError
from .planner import plan_select
from .sql import CreateTable, Describe, Explain, Insert, Select, ShowTables, parse
from .storage import Table


class Result:
    def __init__(self, columns, rows, elapsed=0.0, plan=None, text=None):
        self.columns = columns
        self.rows = rows
        self.elapsed = elapsed
        self.plan = plan      # root operator, for SELECT and EXPLAIN
        self.text = text      # preformatted output (EXPLAIN, messages)

    def __str__(self):
        footer = f"({len(self.rows)} row{'s' if len(self.rows) != 1 else ''}, {self.elapsed * 1000:.1f} ms)"
        if self.text is not None:
            return f"{self.text}\n({self.elapsed * 1000:.1f} ms)" if self.plan is not None else self.text
        return format_table(self.columns, self.rows) + "\n" + footer


def _fmt(v):
    if v is None:
        return "NULL"
    if isinstance(v, float):
        return f"{v:.4f}".rstrip("0").rstrip(".") if abs(v) < 1e15 else f"{v:.6g}"
    return str(v)


def format_table(columns, rows, max_rows=200):
    shown = [[_fmt(v) for v in row] for row in rows[:max_rows]]
    widths = [max([len(c)] + [len(r[i]) for r in shown]) for i, c in enumerate(columns)]
    numeric = [bool(rows) and isinstance(rows[0][i], (int, float)) for i in range(len(columns))]

    def line(values):
        cells = [v.rjust(w) if num else v.ljust(w) for v, w, num in zip(values, widths, numeric)]
        return "| " + " | ".join(cells) + " |"

    sep = "+-" + "-+-".join("-" * w for w in widths) + "-+"
    out = [sep, line(columns), sep] + [line(r) for r in shown] + [sep]
    if len(rows) > max_rows:
        out.append(f"... {len(rows) - max_rows} more rows")
    return "\n".join(out)


def _infer_type(values):
    for typ, conv in (("INT", int), ("DOUBLE", float)):
        try:
            for v in values:
                conv(v)
            return typ
        except ValueError:
            continue
    return "STRING"


class Engine:
    def __init__(self):
        self.tables = {}

    # --- Python API
    def create_table(self, name, schema, sort_key=None, replace=False):
        name = name.lower()
        if name in self.tables and not replace:
            raise SQLError(f"table '{name}' already exists")
        self.tables[name] = Table(name, schema, sort_key)
        return self.tables[name]

    def insert(self, name, columns):
        """Append {column: values} to a table."""
        self._table(name).append({k.lower(): v for k, v in columns.items()})

    def load_csv(self, name, path, sort_key=None):
        """Create a table from a CSV file with a header row, inferring column types."""
        with open(path, newline="") as f:
            reader = csv.reader(f)
            header = [h.strip().lower() for h in next(reader)]
            data = list(reader)
        columns = list(zip(*data)) if data else [[] for _ in header]
        schema = [(h, _infer_type(col)) for h, col in zip(header, columns)]
        table = self.create_table(name, schema, sort_key, replace=True)
        converters = {"INT": int, "DOUBLE": float, "STRING": str}
        table.append({h: [converters[t](v) for v in col] for (h, t), col in zip(schema, columns)})
        return table

    def _table(self, name):
        try:
            return self.tables[name.lower()]
        except KeyError:
            raise SQLError(f"unknown table '{name}'") from None

    # --- SQL
    def sql(self, text):
        start = time.perf_counter()
        stmt = parse(text)

        if isinstance(stmt, Select):
            root, outputs, labels = plan_select(stmt, self.tables)
            rows = self._run(root, outputs)
            return Result(labels, rows, time.perf_counter() - start, plan=root)

        if isinstance(stmt, Explain):
            root, outputs, _ = plan_select(stmt.select, self.tables)
            rows = self._run(root, outputs) if stmt.analyze else []
            lines = root.explain(analyze=stmt.analyze)
            if stmt.analyze:
                lines.append(f"(query returned {len(rows)} rows; time = time spent in that operator alone)")
            return Result(["plan"], [(l,) for l in lines], time.perf_counter() - start,
                          plan=root, text="\n".join(lines))

        if isinstance(stmt, CreateTable):
            self.create_table(stmt.name, stmt.columns, stmt.sort_key)
            return Result([], [], text=f"created table {stmt.name}")

        if isinstance(stmt, Insert):
            table = self._table(stmt.table)
            names = stmt.columns or table.column_names
            if sorted(names) != sorted(table.column_names):
                raise SQLError("INSERT must give a value for every column (there are no NULLs or defaults)")
            for row in stmt.rows:
                if len(row) != len(names):
                    raise SQLError(f"expected {len(names)} values per row, got {len(row)}")
            table.append({n: [row[i] for row in stmt.rows] for i, n in enumerate(names)})
            return Result([], [], text=f"inserted {len(stmt.rows)} row(s) into {table.name}")

        if isinstance(stmt, ShowTables):
            rows = [(t.name, t.num_rows, len(t.segments)) for t in self.tables.values()]
            return Result(["table", "rows", "segments"], rows, time.perf_counter() - start)

        if isinstance(stmt, Describe):
            table = self._table(stmt.table)
            rows = [(c, t, "yes" if c in table.sort_key else "") for c, t in table.schema]
            return Result(["column", "type", "sort key"], rows, time.perf_counter() - start)

        raise SQLError("unsupported statement")

    @staticmethod
    def _run(root, outputs):
        rows = []
        for chunk in root.execute():
            rows.extend(zip(*(chunk[name].tolist() for name in outputs)))
        return rows
