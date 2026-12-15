-- A filter on the big side (~7% of lineitem): the filtered lineitem is now
-- smaller than orders, so the better build side flips.
SELECT COUNT(*) AS n, SUM(o_totalprice) AS total
FROM lineitem
JOIN orders ON l_orderkey = o_orderkey
WHERE l_shipmode = 'AIR' AND l_quantity >= 35;
