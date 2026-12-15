"""Deterministic sample data in the spirit of TPC-H: customers and orders."""
import numpy as np

REGIONS = ["AFRICA", "AMERICA", "ASIA", "EUROPE", "MIDDLE EAST"]
SEGMENTS = ["AUTOMOBILE", "BUILDING", "FURNITURE", "HOUSEHOLD", "MACHINERY"]


def generate(num_orders=200_000, num_customers=5_000, seed=42):
    """Return {table: (schema, columns, sort_key)}."""
    rng = np.random.default_rng(seed)
    custkeys = np.arange(1, num_customers + 1)
    customers = {
        "c_custkey": custkeys,
        "c_name": [f"Customer#{k:06d}" for k in custkeys],
        "c_region": rng.choice(REGIONS, num_customers).tolist(),
        "c_segment": rng.choice(SEGMENTS, num_customers).tolist(),
    }
    days = rng.integers(0, 731, num_orders)
    orders = {
        "o_orderkey": np.arange(1, num_orders + 1),
        "o_custkey": rng.integers(1, num_customers + 1, num_orders),
        "o_orderdate": (np.datetime64("2023-01-01") + days).astype(str).tolist(),
        "o_status": rng.choice(["F", "O", "P"], num_orders, p=[0.5, 0.4, 0.1]).tolist(),
        "o_totalprice": np.round(rng.gamma(2.0, 150.0, num_orders), 2),
        "o_quantity": rng.integers(1, 51, num_orders),
    }
    return {
        "customers": ([("c_custkey", "INT"), ("c_name", "VARCHAR"), ("c_region", "VARCHAR"),
                       ("c_segment", "VARCHAR")], customers, None),
        # Sorted by date, so zone maps can skip segments for date-range queries.
        "orders": ([("o_orderkey", "INT"), ("o_custkey", "INT"), ("o_orderdate", "DATE"),
                    ("o_status", "VARCHAR"), ("o_totalprice", "DOUBLE"), ("o_quantity", "INT")],
                   orders, ["o_orderdate"]),
    }


def load_demo(engine, **kwargs):
    for name, (schema, columns, sort_key) in generate(**kwargs).items():
        engine.create_table(name, schema, sort_key=sort_key, replace=True)
        engine.insert(name, columns)
