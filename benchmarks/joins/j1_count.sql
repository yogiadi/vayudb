-- Plain join of the two biggest tables: every lineitem row finds its order.
SELECT COUNT(*)
FROM lineitem
JOIN orders ON l_orderkey = o_orderkey;
