-- Big-to-big many-to-many join (as in TPC-H Q21): each order's lineitems paired
-- with the other lineitems of the same order. The output is larger than either input.
SELECT COUNT(*)
FROM lineitem l1
JOIN lineitem l2 ON l1.l_orderkey = l2.l_orderkey AND l1.l_suppkey <> l2.l_suppkey;
