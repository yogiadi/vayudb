-- One month of orders (~1%) joined with all lineitems. A runtime filter built from
-- the orders side can skip most lineitem files and rows before the join.
SELECT COUNT(*) AS n, SUM(l_extendedprice) AS revenue
FROM lineitem
JOIN orders ON l_orderkey = o_orderkey
WHERE o_orderdate >= DATE '1995-03-01' AND o_orderdate < DATE '1995-04-01';
