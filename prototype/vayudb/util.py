import numpy as np


def factorize(values):
    """Map each value to a dense integer code that preserves sort order.

    factorize(['b', 'a', 'b']) -> codes [1, 0, 1], uniques ['a', 'b']

    Integer codes are the workhorse of vectorized GROUP BY and ORDER BY: once every
    key is an int, grouping is `bincount` and sorting is `lexsort`, for any key type.
    """
    uniques, codes = np.unique(values, return_inverse=True)
    return codes.reshape(-1).astype(np.int64), uniques


def group_codes(key_arrays):
    """Combine several key columns into one dense group id per row."""
    codes, _ = factorize(key_arrays[0])
    for arr in key_arrays[1:]:
        c, uniques = factorize(arr)
        codes, _ = factorize(codes * len(uniques) + c)
    return codes
