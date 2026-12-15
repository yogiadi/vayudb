"""Expression trees, evaluated a whole column at a time.

`expr.eval(chunk)` returns a numpy array with one value per row of the chunk.
For example `o_totalprice * 2 > 100` is BinOp('>', BinOp('*', col, 2), 100), and
evaluating it runs two numpy operations over the entire chunk.

The same tree classes serve as the parser's AST. The planner "binds" a tree by
resolving each ColRef to a fully qualified column name ("alias.column").
"""
import operator
import re

import numpy as np

from .errors import SQLError

AGG_FUNCS = {"COUNT", "SUM", "AVG", "MIN", "MAX"}


class Expr:
    def children(self):
        return []

    def map_children(self, fn):
        """Return a copy of this node with fn applied to each child."""
        return self

    def is_agg(self):
        return False

    def contains_agg(self):
        return self.is_agg() or any(c.contains_agg() for c in self.children())

    def walk(self):
        yield self
        for c in self.children():
            yield from c.walk()

    def column_refs(self):
        return [e for e in self.walk() if isinstance(e, ColRef)]

    def eval(self, chunk):
        raise NotImplementedError

    def __repr__(self):
        return str(self)


class ColRef(Expr):
    def __init__(self, name, table=None, resolved=None):
        self.name, self.table, self.resolved = name, table, resolved

    def eval(self, chunk):
        return chunk[self.resolved]

    def __str__(self):
        if self.resolved:
            return self.resolved
        return f"{self.table}.{self.name}" if self.table else self.name


class Literal(Expr):
    def __init__(self, value):
        self.value = value

    def eval(self, chunk):
        if isinstance(self.value, str):
            arr = np.empty(chunk.num_rows, dtype=object)
            arr.fill(self.value)
            return arr
        return np.full(chunk.num_rows, self.value)

    def __str__(self):
        if isinstance(self.value, str):
            return "'" + self.value.replace("'", "''") + "'"
        if isinstance(self.value, bool):
            return "TRUE" if self.value else "FALSE"
        return str(self.value)


def _operand(expr, chunk):
    # A literal is passed to numpy as a plain scalar, which numpy broadcasts, so no
    # array of 4096 copies is built. StarRocks does the same with its ConstColumn.
    return expr.value if isinstance(expr, Literal) else expr.eval(chunk)


_ARITH = {"+": np.add, "-": np.subtract, "*": np.multiply, "/": np.true_divide, "%": np.mod}
_CMP = {"=": operator.eq, "!=": operator.ne, "<": operator.lt,
        "<=": operator.le, ">": operator.gt, ">=": operator.ge}


class BinOp(Expr):
    def __init__(self, op, left, right):
        self.op, self.left, self.right = op, left, right

    def children(self):
        return [self.left, self.right]

    def map_children(self, fn):
        return BinOp(self.op, fn(self.left), fn(self.right))

    def eval(self, chunk):
        left, right = _operand(self.left, chunk), _operand(self.right, chunk)
        try:
            with np.errstate(divide="ignore", invalid="ignore"):
                if self.op in _ARITH:
                    result = _ARITH[self.op](left, right)
                elif self.op in _CMP:
                    result = _CMP[self.op](left, right)
                elif self.op == "AND":
                    result = np.logical_and(left, right)
                else:  # OR
                    result = np.logical_or(left, right)
        except TypeError:
            raise SQLError(f"type mismatch in {self}") from None
        if np.ndim(result) == 0:  # both sides were literals
            result = np.full(chunk.num_rows, result)
        if self.op in _CMP or self.op in ("AND", "OR"):
            result = np.asarray(result, dtype=bool)
        return result

    def __str__(self):
        return f"({self.left} {self.op} {self.right})"


class UnaryOp(Expr):
    def __init__(self, op, operand):
        self.op, self.operand = op, operand

    def children(self):
        return [self.operand]

    def map_children(self, fn):
        return UnaryOp(self.op, fn(self.operand))

    def eval(self, chunk):
        v = self.operand.eval(chunk)
        if self.op == "NOT":
            return np.logical_not(v)
        return np.negative(v)

    def __str__(self):
        return f"(NOT {self.operand})" if self.op == "NOT" else f"(-{self.operand})"


class InList(Expr):
    def __init__(self, expr, values, negated=False):
        self.expr, self.values, self.negated = expr, values, negated

    def children(self):
        return [self.expr]

    def map_children(self, fn):
        return InList(fn(self.expr), self.values, self.negated)

    def eval(self, chunk):
        v = self.expr.eval(chunk)
        vals = [lit.value for lit in self.values]
        if v.dtype == object:
            lookup = set(vals)
            result = np.fromiter((x in lookup for x in v), dtype=bool, count=len(v))
        else:
            result = np.isin(v, vals)
        return ~result if self.negated else result

    def __str__(self):
        vals = ", ".join(str(v) for v in self.values)
        return f"({self.expr} {'NOT ' if self.negated else ''}IN ({vals}))"


class Like(Expr):
    def __init__(self, expr, pattern, negated=False):
        self.expr, self.pattern, self.negated = expr, pattern, negated
        regex = "".join(".*" if ch == "%" else "." if ch == "_" else re.escape(ch) for ch in pattern)
        self._regex = re.compile(regex, re.S)

    def children(self):
        return [self.expr]

    def map_children(self, fn):
        return Like(fn(self.expr), self.pattern, self.negated)

    def eval(self, chunk):
        v = self.expr.eval(chunk)
        match = self._regex.fullmatch
        result = np.fromiter((match(str(x)) is not None for x in v), dtype=bool, count=len(v))
        return ~result if self.negated else result

    def __str__(self):
        return f"({self.expr} {'NOT ' if self.negated else ''}LIKE {Literal(self.pattern)})"


def _str_map(fn, out_dtype=object):
    def apply(arr):
        if out_dtype is object:
            out = np.empty(len(arr), dtype=object)
            out[:] = [fn(x) for x in arr]
            return out
        return np.fromiter((fn(x) for x in arr), dtype=out_dtype, count=len(arr))
    return apply


def _const_int(arr, default=0):
    return int(arr[0]) if len(arr) else default


def _substr(s, pos, length=None):
    """SUBSTR(s, pos[, len]) with a 1-based, positive start position."""
    start = max(_const_int(pos, 1) - 1, 0)
    n = None if length is None else _const_int(length)
    return _str_map(lambda x: x[start:] if n is None else x[start:start + n])(s)


def _round(x, digits=None):
    return np.round(x.astype(np.float64), 0 if digits is None else _const_int(digits))


# Scalar functions take and return whole columns. Adding one is a one-liner.
SCALAR_FUNCS = {
    "ABS": np.abs,
    "ROUND": _round,
    "UPPER": _str_map(str.upper),
    "LOWER": _str_map(str.lower),
    "LENGTH": _str_map(len, np.int64),
    "SUBSTR": _substr,
}


class FuncCall(Expr):
    def __init__(self, name, args, star=False, distinct=False):
        self.name, self.args, self.star, self.distinct = name, args, star, distinct

    def children(self):
        return list(self.args)

    def map_children(self, fn):
        return FuncCall(self.name, [fn(a) for a in self.args], self.star, self.distinct)

    def is_agg(self):
        return self.name in AGG_FUNCS

    def eval(self, chunk):
        if self.is_agg():
            raise SQLError(f"aggregate {self} is not allowed here")
        try:
            return SCALAR_FUNCS[self.name](*[a.eval(chunk) for a in self.args])
        except TypeError:
            raise SQLError(f"bad arguments to {self}") from None

    def __str__(self):
        if self.star:
            return f"{self.name}(*)"
        args = ", ".join(str(a) for a in self.args)
        return f"{self.name}({'DISTINCT ' if self.distinct else ''}{args})"


class Star(Expr):
    """`*` or `t.*` in a select list; expanded away by the planner."""

    def __init__(self, table=None):
        self.table = table

    def __str__(self):
        return f"{self.table}.*" if self.table else "*"


def rewrite(expr, fn):
    """Top-down rewrite: fn(node) returns a replacement, or None to recurse into children."""
    replacement = fn(expr)
    if replacement is not None:
        return replacement
    return expr.map_children(lambda child: rewrite(child, fn))


def split_conjuncts(expr):
    """a AND (b AND c) -> [a, b, c]"""
    if expr is None:
        return []
    if isinstance(expr, BinOp) and expr.op == "AND":
        return split_conjuncts(expr.left) + split_conjuncts(expr.right)
    return [expr]


def and_all(exprs):
    result = exprs[0]
    for e in exprs[1:]:
        result = BinOp("AND", result, e)
    return result


def display_name(expr):
    text = str(expr)
    if text.startswith("(") and text.endswith(")"):
        text = text[1:-1]
    return text
