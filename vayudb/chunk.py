"""Chunk: the unit of data that flows between operators.

A chunk is a batch of up to CHUNK_SIZE rows stored column by column (a dict of
column name -> numpy array). Operators work on whole columns at a time instead of
one row at a time. This is "vectorized execution", the core idea behind StarRocks'
BE (its C++ class is also called Chunk). It wins because the per-row interpreter
overhead disappears: one numpy call filters 4096 values in a tight loop.
"""
import numpy as np

CHUNK_SIZE = 4096


class Chunk:
    __slots__ = ("columns", "num_rows")

    def __init__(self, columns, num_rows=None):
        self.columns = dict(columns)
        if num_rows is None:
            num_rows = len(next(iter(self.columns.values()))) if self.columns else 0
        self.num_rows = int(num_rows)

    def __getitem__(self, name):
        return self.columns[name]

    def filter(self, mask):
        """Keep the rows where the boolean mask is True."""
        return Chunk({k: v[mask] for k, v in self.columns.items()}, int(np.count_nonzero(mask)))

    def take(self, indices):
        """Gather rows by position (used by joins and sorts)."""
        return Chunk({k: v[indices] for k, v in self.columns.items()}, len(indices))

    def slice(self, start, stop):
        stop = min(stop, self.num_rows)
        return Chunk({k: v[start:stop] for k, v in self.columns.items()}, max(0, stop - start))

    @staticmethod
    def concat(chunks):
        chunks = list(chunks)
        if not chunks:
            return Chunk({}, 0)
        if len(chunks) == 1:
            return chunks[0]
        names = list(chunks[0].columns)
        return Chunk(
            {n: np.concatenate([c[n] for c in chunks]) for n in names},
            sum(c.num_rows for c in chunks),
        )

    def __repr__(self):
        return f"Chunk({self.num_rows} rows, columns={list(self.columns)})"
