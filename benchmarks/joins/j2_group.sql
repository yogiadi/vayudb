-- Join, then aggregate on a column from the build side.
SELECT o_orderpriority, COUNT(*) AS n, SUM(l_extendedprice) AS revenue
FROM lineitem
JOIN orders ON l_orderkey = o_orderkey
GROUP BY o_orderpriority
ORDER BY o_orderpriority;
