"""Column types. Every column is a numpy array:

    INT    -> int64
    DOUBLE -> float64
    STRING -> object array of Python str  (dates are stored as 'YYYY-MM-DD' strings,
                                            which sort and compare correctly)
"""
import numpy as np

from .errors import SQLError

INT, DOUBLE, STRING = "INT", "DOUBLE", "STRING"

_ALIASES = {
    "INT": INT, "INTEGER": INT, "BIGINT": INT, "SMALLINT": INT, "TINYINT": INT,
    "DOUBLE": DOUBLE, "FLOAT": DOUBLE, "DECIMAL": DOUBLE, "REAL": DOUBLE,
    "STRING": STRING, "VARCHAR": STRING, "CHAR": STRING, "TEXT": STRING,
    "DATE": STRING, "DATETIME": STRING,
}


def normalize_type(name):
    try:
        return _ALIASES[name.upper()]
    except KeyError:
        raise SQLError(f"unsupported column type: {name}") from None


def to_array(values, typ):
    """Convert a sequence of Python values into the numpy array for a column type."""
    try:
        if typ == INT:
            return np.asarray(values, dtype=np.int64)
        if typ == DOUBLE:
            return np.asarray(values, dtype=np.float64)
    except (TypeError, ValueError) as e:
        raise SQLError(f"cannot convert values to {typ}: {e}") from None
    arr = np.empty(len(values), dtype=object)
    arr[:] = [str(v) for v in values]
    return arr
