"""Physical operators: the executable plan tree.

Each operator is a pull-based iterator: `execute()` yields Chunks, and it pulls
Chunks from its children as it needs them (the "Volcano" model, but a batch at a
time instead of a row at a time).

    Scan -> Filter -> HashJoin -> HashAggregate -> Project -> TopN

Some operators stream: Scan, Filter, Project, Limit and the probe side of
HashJoin. Others are pipeline breakers that must consume all input before they
emit anything: HashAggregate, Sort, and the build side of HashJoin. StarRocks
cuts its plan into "pipelines" at exactly these breakers and runs each pipeline
on many threads with a push model. This prototype keeps one thread and pulls.

Every operator records rows, chunks and time, which EXPLAIN ANALYZE prints. That
output is a small version of a StarRocks query profile.
"""
import time

import numpy as np

from .chunk import CHUNK_SIZE, Chunk
from .errors import SQLError
from .expr import BinOp, ColRef, Literal, and_all
from .util import factorize, group_codes


class Operator:
    def __init__(self, *children):
        self.children = list(children)
        self.stats = {"rows": 0, "chunks": 0, "time": 0.0}

    def execute(self):
        """Yield the output chunks and record statistics."""
        it = self._execute()
        while True:
            t0 = time.perf_counter()
            try:
                chunk = next(it)
            except StopIteration:
                self.stats["time"] += time.perf_counter() - t0
                return
            self.stats["time"] += time.perf_counter() - t0
            self.stats["rows"] += chunk.num_rows
            self.stats["chunks"] += 1
            yield chunk

    def _execute(self):
        raise NotImplementedError

    # --- planning helpers
    def estimated_rows(self):
        return self.children[0].estimated_rows()

    # --- EXPLAIN
    def label(self):
        return type(self).__name__.removesuffix("Op")

    def details(self):
        return ""

    def profile_extra(self):
        return ""

    def explain(self, analyze=False):
        lines = []
        self._explain(lines, "", "", analyze)
        return lines

    def _explain(self, lines, prefix, child_prefix, analyze):
        text = self.label()
        if self.details():
            text += f"  [{self.details()}]"
        lines.append(prefix + text)
        if analyze:
            own = self.stats["time"] - sum(c.stats["time"] for c in self.children)
            stats = f"rows={self.stats['rows']:,}  time={max(own, 0) * 1000:.2f} ms"
            extra = self.profile_extra()
            pad = child_prefix + ("│  " if self.children else "   ")
            lines.append(f"{pad}» {stats}{'  ' + extra if extra else ''}")
        for i, child in enumerate(self.children):
            last = i == len(self.children) - 1
            child._explain(lines, child_prefix + ("└─ " if last else "├─ "),
                           child_prefix + ("   " if last else "│  "), analyze)


# ---------------------------------------------------------------- scan

_FLIP = {"=": "=", "!=": "!=", "<": ">", "<=": ">=", ">": "<", ">=": "<="}


def zone_filter(pred):
    """Turn `col <op> literal` into (column, op, value) for zone-map pruning."""
    if isinstance(pred, BinOp) and pred.op in _FLIP:
        left, right = pred.left, pred.right
        if isinstance(left, ColRef) and isinstance(right, Literal):
            return left.resolved.split(".", 1)[1], pred.op, right.value
        if isinstance(right, ColRef) and isinstance(left, Literal):
            return right.resolved.split(".", 1)[1], _FLIP[pred.op], left.value
    return None


def may_match(zone, op, value):
    """Could any value in [lo, hi] satisfy `x <op> value`?"""
    lo, hi = zone
    try:
        if op == "=":
            return lo <= value <= hi
        if op == "<":
            return lo < value
        if op == "<=":
            return lo <= value
        if op == ">":
            return hi > value
        if op == ">=":
            return hi >= value
        return not (lo == hi == value)  # "!="
    except TypeError:
        return True


class ScanOp(Operator):
    """Read the needed columns segment by segment and apply pushed-down predicates.

    Three optimizations live here, as in a real OLAP scan:
      * column pruning: only the columns the query uses are read;
      * zone-map pruning: segments whose min/max rule out a match are skipped;
      * predicate pushdown: filters run here, before any data reaches a join.
    """

    def __init__(self, table, alias, columns, predicates):
        super().__init__()
        self.table, self.alias, self.columns = table, alias, columns
        self.predicates = predicates
        self.predicate = and_all(predicates) if predicates else None
        self.zone_filters = [z for z in map(zone_filter, predicates) if z]
        self.stats.update(segments=0, pruned=0)

    def label(self):
        alias = f" AS {self.alias}" if self.alias != self.table.name else ""
        return f"Scan {self.table.name}{alias}"

    def details(self):
        parts = [f"columns: {', '.join(self.columns)}"]
        if self.predicate is not None:
            parts.append(f"predicate: {self.predicate}")
        if self.zone_filters:
            parts.append(f"zone-map filters: {len(self.zone_filters)}")
        return "; ".join(parts)

    def profile_extra(self):
        s = self.stats
        return f"segments read={s['segments'] - s['pruned']}/{len(self.table.segments)}, pruned={s['pruned']}"

    def estimated_rows(self):
        return self.table.num_rows * (0.3 ** len(self.predicates))

    def _execute(self):
        for seg in self.table.segments:
            self.stats["segments"] += 1
            if not all(may_match(seg.zone_map[c], op, v) for c, op, v in self.zone_filters):
                self.stats["pruned"] += 1
                continue
            for start in range(0, seg.num_rows, CHUNK_SIZE):
                chunk = Chunk({f"{self.alias}.{c}": seg.columns[c][start:start + CHUNK_SIZE]
                               for c in self.columns})
                if self.predicate is not None:
                    chunk = chunk.filter(self.predicate.eval(chunk))
                if chunk.num_rows:
                    yield chunk


# ---------------------------------------------------------------- streaming operators

class FilterOp(Operator):
    def __init__(self, child, predicate):
        super().__init__(child)
        self.predicate = predicate

    def details(self):
        return str(self.predicate)

    def estimated_rows(self):
        return self.children[0].estimated_rows() * 0.3

    def _execute(self):
        for chunk in self.children[0].execute():
            chunk = chunk.filter(self.predicate.eval(chunk))
            if chunk.num_rows:
                yield chunk


class ProjectOp(Operator):
    def __init__(self, child, outputs):
        super().__init__(child)
        self.outputs = outputs  # [(output name, expr)]

    def details(self):
        return ", ".join(f"{name} := {expr}" for name, expr in self.outputs)

    def _execute(self):
        for chunk in self.children[0].execute():
            yield Chunk({name: expr.eval(chunk) for name, expr in self.outputs}, chunk.num_rows)


class LimitOp(Operator):
    def __init__(self, child, limit):
        super().__init__(child)
        self.limit = limit

    def details(self):
        return str(self.limit)

    def _execute(self):
        remaining = self.limit
        if remaining <= 0:
            return
        for chunk in self.children[0].execute():
            if chunk.num_rows >= remaining:
                yield chunk.slice(0, remaining)
                return  # stop pulling, so the scan below never reads the remaining segments
            remaining -= chunk.num_rows
            yield chunk


# ---------------------------------------------------------------- hash join

def _row_keys(arrays):
    if len(arrays) == 1:
        return arrays[0].tolist()
    return list(zip(*(a.tolist() for a in arrays)))


class HashJoinOp(Operator):
    """Inner equi-join.

    Build phase: read the whole (smaller) build side into a hash table, key -> row ids.
    Probe phase: stream the probe side chunk by chunk, look each key up, and gather
    the matching rows from both sides with `take`.
    """

    def __init__(self, probe, build, probe_keys, build_keys):
        super().__init__(probe, build)
        self.probe_keys, self.build_keys = probe_keys, build_keys

    def details(self):
        keys = ", ".join(f"{p} = {b}" for p, b in zip(self.probe_keys, self.build_keys))
        return f"{keys}; probe = first child, build = second child"

    def profile_extra(self):
        return f"build rows={self.stats.get('build_rows', 0):,}, distinct keys={self.stats.get('hash_keys', 0):,}"

    def estimated_rows(self):
        return max(c.estimated_rows() for c in self.children)

    def _execute(self):
        probe, build_op = self.children
        build = Chunk.concat(build_op.execute())
        self.stats["build_rows"] = build.num_rows
        if build.num_rows == 0:
            return
        hash_table = {}
        for row, key in enumerate(_row_keys([e.eval(build) for e in self.build_keys])):
            hash_table.setdefault(key, []).append(row)
        self.stats["hash_keys"] = len(hash_table)

        for chunk in probe.execute():
            probe_rows, build_rows = [], []
            for row, key in enumerate(_row_keys([e.eval(chunk) for e in self.probe_keys])):
                matches = hash_table.get(key)
                if matches:
                    probe_rows.extend([row] * len(matches))
                    build_rows.extend(matches)
            if probe_rows:
                columns = chunk.take(np.array(probe_rows)).columns
                columns.update(build.take(np.array(build_rows)).columns)
                yield Chunk(columns, len(probe_rows))


# ---------------------------------------------------------------- aggregation

def _aggregate(agg, data, codes, num_groups):
    """Compute one aggregate for every group at once. codes[i] = group of row i."""
    if agg.star:
        return np.bincount(codes, minlength=num_groups).astype(np.int64)
    x = agg.args[0].eval(data)
    if agg.name == "COUNT":
        if agg.distinct:
            value_codes, uniques = factorize(x)
            pairs = np.unique(codes * len(uniques) + value_codes)  # distinct (group, value)
            return np.bincount(pairs // len(uniques), minlength=num_groups).astype(np.int64)
        return np.bincount(codes, minlength=num_groups).astype(np.int64)
    if agg.name in ("SUM", "AVG"):
        if x.dtype == object:
            raise SQLError(f"{agg.name} needs a numeric argument: {agg}")
        if agg.name == "SUM" and x.dtype.kind in "iub":
            out = np.zeros(num_groups, dtype=np.int64)
            np.add.at(out, codes, x)
            return out
        sums = np.bincount(codes, weights=x.astype(np.float64), minlength=num_groups)
        return sums if agg.name == "SUM" else sums / np.bincount(codes, minlength=num_groups)
    # MIN / MAX: sort rows by (group, value), then take the first/last row of each group.
    order = np.lexsort((factorize(x)[0], codes))
    sorted_codes = codes[order]
    starts = np.flatnonzero(np.r_[True, sorted_codes[1:] != sorted_codes[:-1]])
    if agg.name == "MIN":
        return x[order[starts]]
    ends = np.r_[starts[1:] - 1, len(order) - 1]
    return x[order[ends]]


class HashAggregateOp(Operator):
    """GROUP BY + aggregates, fully vectorized.

    Rows are mapped to dense group ids (see util.group_codes); each aggregate is
    then a single numpy call such as bincount. StarRocks instead aggregates
    incrementally into a hash table and splits the work into two phases
    (local pre-aggregation, then a merge across nodes). This version materializes
    its input first, which keeps the code short.
    """

    def __init__(self, child, group, aggs):
        super().__init__(child)
        self.group, self.aggs = group, aggs  # [(output name, expr)], [(output name, FuncCall)]

    def label(self):
        return "Distinct" if not self.aggs else "HashAggregate"

    def details(self):
        parts = []
        if self.group:
            parts.append("group by: " + ", ".join(f"{n} := {e}" for n, e in self.group))
        if self.aggs:
            parts.append("aggs: " + ", ".join(f"{n} := {e}" for n, e in self.aggs))
        return "; ".join(parts)

    def profile_extra(self):
        return f"groups={self.stats.get('groups', 0):,}"

    def _execute(self):
        data = Chunk.concat(self.children[0].execute())
        n = data.num_rows
        if not self.group:  # global aggregate: always exactly one output row
            self.stats["groups"] = 1
            cols = {}
            for name, agg in self.aggs:
                if n == 0:
                    cols[name] = np.array([0] if agg.name == "COUNT" else [None], dtype=object)
                else:
                    cols[name] = _aggregate(agg, data, np.zeros(n, dtype=np.int64), 1)
            yield Chunk(cols, 1)
            return
        if n == 0:
            return
        keys = [expr.eval(data) for _, expr in self.group]
        codes = group_codes(keys)
        num_groups = int(codes.max()) + 1
        self.stats["groups"] = num_groups
        _, first_row = np.unique(codes, return_index=True)
        cols = {name: key[first_row] for (name, _), key in zip(self.group, keys)}
        for name, agg in self.aggs:
            cols[name] = _aggregate(agg, data, codes, num_groups)
        yield Chunk(cols, num_groups)


# ---------------------------------------------------------------- sorting

def sort_indices(chunk, keys):
    """Row order for ORDER BY. Each key becomes order-preserving int codes (negated for
    DESC), so one lexsort handles any mix of types and directions."""
    columns = []
    for expr, desc in reversed(keys):  # lexsort treats its *last* key as the primary one
        codes, _ = factorize(expr.eval(chunk))
        columns.append(-codes if desc else codes)
    return np.lexsort(columns)


def _describe_keys(keys):
    return ", ".join(f"{e}{' DESC' if d else ''}" for e, d in keys)


class SortOp(Operator):
    def __init__(self, child, keys):
        super().__init__(child)
        self.keys = keys

    def details(self):
        return _describe_keys(self.keys)

    def _execute(self):
        data = Chunk.concat(self.children[0].execute())
        if data.num_rows == 0:
            return
        order = sort_indices(data, self.keys)
        for start in range(0, data.num_rows, CHUNK_SIZE):
            yield data.take(order[start:start + CHUNK_SIZE])


class TopNOp(Operator):
    """ORDER BY ... LIMIT n without sorting everything: keep only the best n rows seen
    so far, and trim the buffer whenever it grows too large."""

    def __init__(self, child, keys, limit):
        super().__init__(child)
        self.keys, self.limit = keys, limit

    def details(self):
        return f"{_describe_keys(self.keys)}; limit {self.limit}"

    def _execute(self):
        if self.limit <= 0:
            return
        buffer = None
        for chunk in self.children[0].execute():
            buffer = chunk if buffer is None else Chunk.concat([buffer, chunk])
            if buffer.num_rows >= max(2 * self.limit, CHUNK_SIZE):
                buffer = buffer.take(sort_indices(buffer, self.keys)[: self.limit])
        if buffer is not None:
            yield buffer.take(sort_indices(buffer, self.keys)[: self.limit])
