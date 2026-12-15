"""Tokenizer and recursive-descent parser for a small SQL dialect.

Supported:
  SELECT [DISTINCT] items FROM t [alias] [, t2 | [INNER] JOIN t2 ON cond]...
         [WHERE cond] [GROUP BY exprs] [HAVING cond] [ORDER BY expr [ASC|DESC], ...] [LIMIT n]
  EXPLAIN [ANALYZE] SELECT ...
  CREATE TABLE t (col TYPE, ...) [ORDER BY (cols)]
  INSERT INTO t [(cols)] VALUES (...), (...)
  SHOW TABLES / DESCRIBE t

Identifiers are case-insensitive (they are lower-cased); string literals are not.
"""
import re
from collections import namedtuple
from dataclasses import dataclass, field

from .errors import SQLError
from .expr import BinOp, ColRef, FuncCall, InList, Like, Literal, Star, UnaryOp

KEYWORDS = {
    "SELECT", "DISTINCT", "FROM", "WHERE", "GROUP", "BY", "HAVING", "ORDER", "ASC", "DESC",
    "LIMIT", "JOIN", "INNER", "LEFT", "RIGHT", "FULL", "OUTER", "CROSS", "ON", "AS",
    "AND", "OR", "NOT", "IN", "LIKE", "BETWEEN", "TRUE", "FALSE", "NULL", "IS",
    "EXPLAIN", "ANALYZE", "CREATE", "TABLE", "INSERT", "INTO", "VALUES",
    "SHOW", "TABLES", "DESCRIBE", "UNION",
}

_TOKEN = re.compile(r"""
    (?P<ws>\s+|--[^\n]*)
  | (?P<num>\d+\.\d*(?:[eE][-+]?\d+)?|\.\d+(?:[eE][-+]?\d+)?|\d+(?:[eE][-+]?\d+)?)
  | (?P<str>'(?:[^']|'')*')
  | (?P<qid>`[^`]+`|"[^"]+")
  | (?P<id>[A-Za-z_][A-Za-z0-9_]*)
  | (?P<op><=|>=|<>|!=|=|<|>|\+|-|\*|/|%|\(|\)|,|\.|;)
""", re.X)

Token = namedtuple("Token", "kind value pos")


def tokenize(text):
    tokens, pos = [], 0
    while pos < len(text):
        m = _TOKEN.match(text, pos)
        if not m:
            raise SQLError(f"unexpected character {text[pos]!r} at position {pos}")
        kind, val, start, pos = m.lastgroup, m.group(m.lastgroup), m.start(), m.end()
        if kind == "ws":
            continue
        if kind == "num":
            is_float = any(ch in val for ch in ".eE")
            tokens.append(Token("NUM", float(val) if is_float else int(val), start))
        elif kind == "str":
            tokens.append(Token("STR", val[1:-1].replace("''", "'"), start))
        elif kind == "qid":
            tokens.append(Token("ID", val[1:-1].lower(), start))
        elif kind == "id":
            upper = val.upper()
            if upper in KEYWORDS:
                tokens.append(Token("KW", upper, start))
            else:
                tokens.append(Token("ID", val.lower(), start))
        else:
            tokens.append(Token("OP", "!=" if val == "<>" else val, start))
    tokens.append(Token("EOF", None, len(text)))
    return tokens


# ---------------------------------------------------------------- statements

@dataclass
class TableRef:
    name: str
    alias: str


@dataclass
class Select:
    items: list                 # [(expr, alias or None)]
    from_table: TableRef
    joins: list = field(default_factory=list)      # [(TableRef, on-condition or None)]
    where: object = None
    group_by: list = field(default_factory=list)
    having: object = None
    order_by: list = field(default_factory=list)   # [(expr, descending)]
    limit: int = None
    distinct: bool = False


@dataclass
class Explain:
    select: Select
    analyze: bool


@dataclass
class CreateTable:
    name: str
    columns: list               # [(name, type)]
    sort_key: list


@dataclass
class Insert:
    table: str
    columns: list               # or None for "all columns in order"
    rows: list                  # [[python values]]


@dataclass
class ShowTables:
    pass


@dataclass
class Describe:
    table: str


# ---------------------------------------------------------------- parser

class Parser:
    def __init__(self, text):
        self.tokens = tokenize(text)
        self.i = 0

    # --- token helpers
    def peek(self, k=0):
        return self.tokens[min(self.i + k, len(self.tokens) - 1)]

    def advance(self):
        tok = self.tokens[self.i]
        self.i += 1
        return tok

    def is_kw(self, *kws, k=0):
        t = self.peek(k)
        return t.kind == "KW" and t.value in kws

    def is_op(self, *ops, k=0):
        t = self.peek(k)
        return t.kind == "OP" and t.value in ops

    def accept_kw(self, kw):
        if self.is_kw(kw):
            self.advance()
            return True
        return False

    def accept_op(self, op):
        if self.is_op(op):
            self.advance()
            return True
        return False

    def expect_kw(self, kw):
        if not self.accept_kw(kw):
            self.error(f"expected {kw}")

    def expect_op(self, op):
        if not self.accept_op(op):
            self.error(f"expected '{op}'")

    def expect_ident(self, what="identifier"):
        tok = self.peek()
        if tok.kind != "ID":
            self.error(f"expected {what}")
        self.advance()
        return tok.value

    def error(self, msg):
        tok = self.peek()
        where = "end of input" if tok.kind == "EOF" else repr(tok.value)
        raise SQLError(f"{msg} near {where} (position {tok.pos})")

    # --- statements
    def parse_statement(self):
        if self.accept_kw("EXPLAIN"):
            analyze = self.accept_kw("ANALYZE")
            stmt = Explain(self.parse_select(), analyze)
        elif self.is_kw("SELECT"):
            stmt = self.parse_select()
        elif self.is_kw("CREATE"):
            stmt = self.parse_create()
        elif self.is_kw("INSERT"):
            stmt = self.parse_insert()
        elif self.accept_kw("SHOW"):
            self.expect_kw("TABLES")
            stmt = ShowTables()
        elif self.accept_kw("DESCRIBE") or self.accept_kw("DESC"):
            stmt = Describe(self.expect_ident("table name"))
        else:
            self.error("expected SELECT, EXPLAIN, CREATE, INSERT, SHOW or DESCRIBE")
        self.accept_op(";")
        if self.peek().kind != "EOF":
            self.error("unexpected input after end of statement")
        return stmt

    def parse_select(self):
        self.expect_kw("SELECT")
        distinct = self.accept_kw("DISTINCT")
        items = [self.parse_select_item()]
        while self.accept_op(","):
            items.append(self.parse_select_item())
        self.expect_kw("FROM")
        stmt = Select(items=items, from_table=self.parse_table_ref(), distinct=distinct)

        while True:
            if self.accept_op(","):
                stmt.joins.append((self.parse_table_ref(), None))
                continue
            if self.is_kw("LEFT", "RIGHT", "FULL", "OUTER", "CROSS"):
                self.error("only INNER joins are supported")
            if self.accept_kw("INNER"):
                self.expect_kw("JOIN")
            elif not self.accept_kw("JOIN"):
                break
            table = self.parse_table_ref()
            self.expect_kw("ON")
            stmt.joins.append((table, self.parse_expr()))

        if self.accept_kw("WHERE"):
            stmt.where = self.parse_expr()
        if self.accept_kw("GROUP"):
            self.expect_kw("BY")
            stmt.group_by = self.parse_expr_list()
        if self.accept_kw("HAVING"):
            stmt.having = self.parse_expr()
        if self.accept_kw("ORDER"):
            self.expect_kw("BY")
            while True:
                expr = self.parse_expr()
                desc = self.accept_kw("DESC")
                if not desc:
                    self.accept_kw("ASC")
                stmt.order_by.append((expr, desc))
                if not self.accept_op(","):
                    break
        if self.accept_kw("LIMIT"):
            tok = self.advance()
            if tok.kind != "NUM" or not isinstance(tok.value, int):
                self.i -= 1
                self.error("LIMIT expects an integer")
            stmt.limit = tok.value
        if self.is_kw("UNION"):
            self.error("UNION is not supported")
        return stmt

    def parse_select_item(self):
        if self.accept_op("*"):
            return Star(), None
        if self.peek().kind == "ID" and self.is_op(".", k=1) and self.is_op("*", k=2):
            table = self.advance().value
            self.advance(), self.advance()
            return Star(table), None
        expr = self.parse_expr()
        if self.accept_kw("AS"):
            return expr, self.expect_ident("column alias")
        if self.peek().kind == "ID":
            return expr, self.advance().value
        return expr, None

    def parse_table_ref(self):
        name = self.expect_ident("table name")
        if self.accept_kw("AS"):
            return TableRef(name, self.expect_ident("table alias"))
        if self.peek().kind == "ID":
            return TableRef(name, self.advance().value)
        return TableRef(name, name)

    def parse_create(self):
        self.expect_kw("CREATE")
        self.expect_kw("TABLE")
        name = self.expect_ident("table name")
        self.expect_op("(")
        columns = []
        while True:
            col = self.expect_ident("column name")
            typ = self.expect_ident("column type")
            if self.accept_op("("):  # VARCHAR(20), DECIMAL(10, 2): size is ignored
                while not self.accept_op(")"):
                    if self.peek().kind == "EOF":
                        self.error("unclosed '('")
                    self.advance()
            columns.append((col, typ))
            if not self.accept_op(","):
                break
        self.expect_op(")")
        sort_key = []
        if self.accept_kw("ORDER"):
            self.expect_kw("BY")
            self.expect_op("(")
            sort_key = [self.expect_ident("column name")]
            while self.accept_op(","):
                sort_key.append(self.expect_ident("column name"))
            self.expect_op(")")
        return CreateTable(name, columns, sort_key)

    def parse_insert(self):
        self.expect_kw("INSERT")
        self.expect_kw("INTO")
        table = self.expect_ident("table name")
        columns = None
        if self.accept_op("("):
            columns = [self.expect_ident("column name")]
            while self.accept_op(","):
                columns.append(self.expect_ident("column name"))
            self.expect_op(")")
        self.expect_kw("VALUES")
        rows = []
        while True:
            self.expect_op("(")
            row = []
            for expr in self.parse_expr_list():
                if not isinstance(expr, Literal):
                    self.error("VALUES may only contain literals")
                row.append(expr.value)
            self.expect_op(")")
            rows.append(row)
            if not self.accept_op(","):
                break
        return Insert(table, columns, rows)

    # --- expressions, lowest precedence first
    def parse_expr_list(self):
        exprs = [self.parse_expr()]
        while self.accept_op(","):
            exprs.append(self.parse_expr())
        return exprs

    def parse_expr(self):
        left = self.parse_and()
        while self.accept_kw("OR"):
            left = BinOp("OR", left, self.parse_and())
        return left

    def parse_and(self):
        left = self.parse_not()
        while self.accept_kw("AND"):
            left = BinOp("AND", left, self.parse_not())
        return left

    def parse_not(self):
        if self.accept_kw("NOT"):
            return UnaryOp("NOT", self.parse_not())
        return self.parse_comparison()

    def parse_comparison(self):
        left = self.parse_additive()
        if self.is_op("=", "!=", "<", "<=", ">", ">="):
            op = self.advance().value
            return BinOp(op, left, self.parse_additive())
        negated = False
        if self.is_kw("NOT") and self.is_kw("IN", "LIKE", "BETWEEN", k=1):
            self.advance()
            negated = True
        if self.accept_kw("IN"):
            self.expect_op("(")
            values = self.parse_expr_list()
            self.expect_op(")")
            if not all(isinstance(v, Literal) for v in values):
                self.error("IN lists may only contain literals")
            return InList(left, values, negated)
        if self.accept_kw("LIKE"):
            tok = self.advance()
            if tok.kind != "STR":
                self.i -= 1
                self.error("LIKE expects a string pattern")
            return Like(left, tok.value, negated)
        if self.accept_kw("BETWEEN"):
            low = self.parse_additive()
            self.expect_kw("AND")
            high = self.parse_additive()
            # Desugar into two comparisons so that zone maps can use each bound.
            expr = BinOp("AND", BinOp(">=", left, low), BinOp("<=", left, high))
            return UnaryOp("NOT", expr) if negated else expr
        if self.is_kw("IS") or self.is_kw("NULL"):
            self.error("NULL is not supported in this prototype")
        return left

    def parse_additive(self):
        left = self.parse_multiplicative()
        while self.is_op("+", "-"):
            op = self.advance().value
            left = BinOp(op, left, self.parse_multiplicative())
        return left

    def parse_multiplicative(self):
        left = self.parse_unary()
        while self.is_op("*", "/", "%"):
            op = self.advance().value
            left = BinOp(op, left, self.parse_unary())
        return left

    def parse_unary(self):
        if self.accept_op("-"):
            operand = self.parse_unary()
            if isinstance(operand, Literal) and isinstance(operand.value, (int, float)):
                return Literal(-operand.value)
            return UnaryOp("-", operand)
        if self.accept_op("+"):
            return self.parse_unary()
        return self.parse_primary()

    def parse_primary(self):
        tok = self.peek()
        if tok.kind in ("NUM", "STR"):
            self.advance()
            return Literal(tok.value)
        if self.accept_kw("TRUE"):
            return Literal(True)
        if self.accept_kw("FALSE"):
            return Literal(False)
        if self.is_kw("NULL"):
            self.error("NULL is not supported in this prototype")
        if self.accept_op("("):
            expr = self.parse_expr()
            self.expect_op(")")
            return expr
        if tok.kind == "ID":
            self.advance()
            if self.accept_op("("):
                name = tok.value.upper()
                if self.accept_op("*"):
                    self.expect_op(")")
                    return FuncCall(name, [], star=True)
                distinct = self.accept_kw("DISTINCT")
                args = [] if self.is_op(")") else self.parse_expr_list()
                self.expect_op(")")
                return FuncCall(name, args, distinct=distinct)
            if self.accept_op("."):
                return ColRef(self.expect_ident("column name"), table=tok.value)
            return ColRef(tok.value)
        self.error("expected an expression")


def parse(text):
    return Parser(text).parse_statement()
