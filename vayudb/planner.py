"""Planner: turns a parsed SELECT into a tree of physical operators.

This is the small-scale version of StarRocks' FE (analyzer + optimizer):

  1. Binding: resolve every column name to "alias.column"; report unknown or
     ambiguous names.
  2. Predicate pushdown: split WHERE and ON into AND-ed conjuncts. A conjunct that
     touches one table becomes a scan predicate. A conjunct `a.x = b.y` becomes a
     hash-join key. Anything left over runs as a Filter just above the join that
     brings its tables together.
  3. Join ordering: greedily pick the next table that has a join condition with
     the tables already joined. Build the hash table on the side with fewer
     *estimated* rows, a tiny stand-in for StarRocks' cost-based optimizer.
  4. Column pruning: each scan reads only the columns the query mentions.
  5. Aggregation: collect aggregate calls into one HashAggregate, then rewrite the
     SELECT, HAVING and ORDER BY expressions to read its output columns.
  6. Projection, then DISTINCT, then Sort / TopN / Limit.
"""
from .errors import SQLError
from .expr import (SCALAR_FUNCS, BinOp, ColRef, FuncCall, Literal, Star, and_all,
                   display_name, rewrite, split_conjuncts)
from .operators import (FilterOp, HashAggregateOp, HashJoinOp, LimitOp, ProjectOp, ScanOp,
                        SortOp, TopNOp)


class Scope:
    """The tables visible to a query, by alias."""

    def __init__(self):
        self.tables = []  # [(alias, Table)]

    def add(self, alias, table):
        if any(a == alias for a, _ in self.tables):
            raise SQLError(f"duplicate table alias '{alias}'")
        self.tables.append((alias, table))

    def resolve(self, ref):
        if ref.table is not None:
            for alias, table in self.tables:
                if alias == ref.table:
                    if ref.name in table.column_names:
                        return f"{alias}.{ref.name}"
                    raise SQLError(f"column '{ref.name}' not found in '{alias}'")
            raise SQLError(f"unknown table or alias '{ref.table}'")
        hits = [alias for alias, table in self.tables if ref.name in table.column_names]
        if not hits:
            raise SQLError(f"unknown column '{ref.name}'")
        if len(hits) > 1:
            raise SQLError(f"column '{ref.name}' is ambiguous (in {', '.join(hits)}); qualify it")
        return f"{hits[0]}.{ref.name}"

    def bind(self, expr):
        def fn(e):
            if isinstance(e, ColRef):
                return e if e.resolved else ColRef(e.name, e.table, self.resolve(e))
            if isinstance(e, Star):
                raise SQLError("'*' is only allowed in the select list or in COUNT(*)")
            if isinstance(e, FuncCall):
                if e.is_agg():
                    if e.distinct and e.name != "COUNT":
                        raise SQLError("DISTINCT is only supported inside COUNT")
                    if not e.star and len(e.args) != 1:
                        raise SQLError(f"{e.name} takes exactly one argument")
                    if e.star and e.name != "COUNT":
                        raise SQLError(f"{e.name}(*) is not valid")
                elif e.name not in SCALAR_FUNCS:
                    raise SQLError(f"unknown function {e.name}")
            return None
        return rewrite(expr, fn)


def aliases_of(expr):
    return {ref.resolved.split(".", 1)[0] for ref in expr.column_refs()}


def _remove(items, gone):
    return [x for x in items if not any(x is g for g in gone)]


def _make_join(left, right, left_keys, right_keys):
    # The build side is held in memory as a hash table, so build on the smaller input.
    if right.estimated_rows() <= left.estimated_rows():
        return HashJoinOp(left, right, left_keys, right_keys)
    return HashJoinOp(right, left, right_keys, left_keys)


def build_join_tree(scope, conjuncts, needed):
    remaining = list(conjuncts)

    # Scans, with single-table predicates pushed into them.
    scans = []
    for alias, table in scope.tables:
        preds = [c for c in remaining if aliases_of(c) == {alias}]
        remaining = _remove(remaining, preds)
        columns = [c for c in table.column_names if f"{alias}.{c}" in needed]
        scans.append(ScanOp(table, alias, columns or table.column_names[:1], preds))

    node, covered, pending = scans[0], {scans[0].alias}, scans[1:]
    while pending:
        for scan in pending:
            keys = []
            for c in remaining:
                if isinstance(c, BinOp) and c.op == "=":
                    left, right = aliases_of(c.left), aliases_of(c.right)
                    if left and right and left <= covered and right == {scan.alias}:
                        keys.append((c, c.left, c.right))
                    elif left and right and right <= covered and left == {scan.alias}:
                        keys.append((c, c.right, c.left))
            if keys:
                break
        else:
            names = ", ".join(s.alias for s in pending)
            raise SQLError(f"no equality join condition connects {names} to the other "
                           "tables (cross joins are not supported)")
        pending.remove(scan)
        remaining = _remove(remaining, [k[0] for k in keys])
        covered = covered | {scan.alias}
        node = _make_join(node, scan, [k[1] for k in keys], [k[2] for k in keys])
        residual = [c for c in remaining if aliases_of(c) and aliases_of(c) <= covered]
        if residual:
            remaining = _remove(remaining, residual)
            node = FilterOp(node, and_all(residual))

    if remaining:  # e.g. constant conditions such as 1 = 1
        node = FilterOp(node, and_all(remaining))
    return node


def plan_aggregate(node, group, exprs):
    """Add a HashAggregate and return (node, post), where post(expr) rewrites an
    expression to read the aggregate's output columns."""
    group_map, group_out = {}, []
    for g in group:
        if str(g) not in group_map:
            group_map[str(g)] = f"__g{len(group_map)}"
            group_out.append((group_map[str(g)], g))

    agg_map, agg_out = {}, []

    def collect(e):
        if e.is_agg():
            if any(a.contains_agg() for a in e.args):
                raise SQLError(f"nested aggregate functions are not allowed: {e}")
            if str(e) not in agg_map:
                agg_map[str(e)] = f"__a{len(agg_map)}"
                agg_out.append((agg_map[str(e)], e))
            return
        for child in e.children():
            collect(child)

    for e in exprs:
        collect(e)

    def post(expr):
        def fn(e):
            key = str(e)
            if key in group_map:
                return ColRef(key, resolved=group_map[key])
            if e.is_agg():
                return ColRef(key, resolved=agg_map[key])
            if isinstance(e, ColRef):
                raise SQLError(f"column '{e}' must appear in GROUP BY or inside an aggregate")
            return None
        return rewrite(expr, fn)

    return HashAggregateOp(node, group_out, agg_out), post


def plan_select(stmt, catalog):
    """Return (root operator, internal output column names, display labels)."""
    scope = Scope()
    for ref in [stmt.from_table] + [t for t, _ in stmt.joins]:
        if ref.name not in catalog:
            raise SQLError(f"unknown table '{ref.name}'")
        scope.add(ref.alias, catalog[ref.name])

    # Expand `*`, and name every output column.
    items = []
    for expr, alias in stmt.items:
        if isinstance(expr, Star):
            matched = [(a, t) for a, t in scope.tables if expr.table in (None, a)]
            if not matched:
                raise SQLError(f"unknown table or alias '{expr.table}'")
            for a, t in matched:
                items.extend((ColRef(c, a), c) for c in t.column_names)
        else:
            items.append((expr, alias or display_name(expr)))
    aliases = {alias: expr for expr, alias in stmt.items if alias}

    def output_ref(e, clause):
        """GROUP BY / ORDER BY may name a select item by position (1, 2...) or alias."""
        if isinstance(e, Literal) and type(e.value) is int:
            if not 1 <= e.value <= len(items):
                raise SQLError(f"{clause} position {e.value} is out of range")
            return items[e.value - 1][0]
        if isinstance(e, ColRef) and e.table is None and e.name in aliases:
            return aliases[e.name]
        return e

    def no_aggs(exprs, clause):
        for e in exprs:
            if e.contains_agg():
                raise SQLError(f"aggregate functions are not allowed in {clause}")
        return exprs

    select = [(scope.bind(e), label) for e, label in items]
    conjuncts = no_aggs([scope.bind(c) for c in split_conjuncts(stmt.where)], "WHERE")
    for _, on in stmt.joins:
        conjuncts += no_aggs([scope.bind(c) for c in split_conjuncts(on)], "ON")
    group = no_aggs([scope.bind(output_ref(g, "GROUP BY")) for g in stmt.group_by], "GROUP BY")
    having = scope.bind(stmt.having) if stmt.having is not None else None
    order = [(scope.bind(output_ref(e, "ORDER BY")), desc) for e, desc in stmt.order_by]

    every_expr = ([e for e, _ in select] + conjuncts + group + [e for e, _ in order]
                  + ([having] if having is not None else []))
    needed = {ref.resolved for e in every_expr for ref in e.column_refs()}

    node = build_join_tree(scope, conjuncts, needed)

    post_agg = [e for e, _ in select] + [e for e, _ in order] + ([having] if having is not None else [])
    if group or any(e.contains_agg() for e in post_agg):
        node, post = plan_aggregate(node, group, post_agg)
        select = [(post(e), label) for e, label in select]
        order = [(post(e), desc) for e, desc in order]
        if having is not None:
            node = FilterOp(node, post(having))
    elif having is not None:
        raise SQLError("HAVING needs GROUP BY or an aggregate")

    # Projection. ORDER BY keys reuse a select output when they match one, and are
    # otherwise computed as hidden extra columns.
    outputs = [(f"__out{i}", e) for i, (e, _) in enumerate(select)]
    by_text = {}
    for name, e in outputs:
        by_text.setdefault(str(e), name)
    sort_keys, hidden = [], []
    for e, desc in order:
        name = by_text.get(str(e))
        if name is None:
            if stmt.distinct:
                raise SQLError("with SELECT DISTINCT, ORDER BY expressions must appear in the select list")
            name = f"__sort{len(hidden)}"
            hidden.append((name, e))
        sort_keys.append((ColRef(name, resolved=name), desc))
    node = ProjectOp(node, outputs + hidden)

    if stmt.distinct:
        node = HashAggregateOp(node, [(n, ColRef(n, resolved=n)) for n, _ in outputs], [])
    if sort_keys and stmt.limit is not None:
        node = TopNOp(node, sort_keys, stmt.limit)
    elif sort_keys:
        node = SortOp(node, sort_keys)
    elif stmt.limit is not None:
        node = LimitOp(node, stmt.limit)

    return node, [n for n, _ in outputs], [label for _, label in select]
