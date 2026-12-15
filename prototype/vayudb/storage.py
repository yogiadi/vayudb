"""Columnar storage: tables made of immutable segments, each with a zone map.

StarRocks stores a table as tablets -> rowsets -> segments. Each segment holds
columns separately and keeps a small index per column, including the min and max
value (the "zone map"). A scan can skip a whole segment when its zone map proves
that no row can match a predicate. For example, `o_orderdate >= '2024-06-01'` cannot
match a segment whose max date is '2024-03-31'.

Zone maps only help when similar values sit together. That is why a table has a
*sort key*: data is sorted by it on load, so each segment covers a narrow range.

Here every append (one INSERT or one load) sorts its batch and cuts it into new
segments, much like a StarRocks load creates a new rowset. Nothing ever merges
segments again (no compaction).
"""
import numpy as np

from .datatypes import normalize_type, to_array
from .errors import SQLError
from .util import factorize

SEGMENT_ROWS = 8192


class Segment:
    def __init__(self, columns):
        self.columns = columns
        self.num_rows = len(next(iter(columns.values())))
        self.zone_map = {name: (arr.min(), arr.max()) for name, arr in columns.items()}


class Table:
    def __init__(self, name, schema, sort_key=None):
        self.name = name.lower()
        self.schema = [(col.lower(), normalize_type(typ)) for col, typ in schema]
        if not self.schema:
            raise SQLError("a table needs at least one column")
        self.sort_key = [k.lower() for k in (sort_key or [])]
        for k in self.sort_key:
            if k not in self.column_names:
                raise SQLError(f"sort key column '{k}' is not in table '{self.name}'")
        self.segments = []

    @property
    def column_names(self):
        return [c for c, _ in self.schema]

    @property
    def num_rows(self):
        return sum(s.num_rows for s in self.segments)

    def append(self, columns):
        """Append a batch given as {column name: sequence of values}."""
        missing = [c for c in self.column_names if c not in columns]
        if missing:
            raise SQLError(f"missing values for column(s): {', '.join(missing)}")
        arrays = {c: to_array(columns[c], t) for c, t in self.schema}
        lengths = {len(a) for a in arrays.values()}
        if len(lengths) != 1:
            raise SQLError("all columns must have the same number of values")
        n = lengths.pop()
        if n == 0:
            return
        if self.sort_key:
            order = np.lexsort([factorize(arrays[k])[0] for k in reversed(self.sort_key)])
            arrays = {c: a[order] for c, a in arrays.items()}
        for start in range(0, n, SEGMENT_ROWS):
            self.segments.append(
                Segment({c: a[start:start + SEGMENT_ROWS] for c, a in arrays.items()})
            )
