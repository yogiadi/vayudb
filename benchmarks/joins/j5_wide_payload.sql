-- Wide string columns carried through the join from both sides: memory-heavy.
SELECT MAX(o_comment) AS max_o_comment, MAX(l_comment) AS max_l_comment, COUNT(*) AS n
FROM lineitem
JOIN orders ON l_orderkey = o_orderkey
WHERE o_orderstatus = 'F';
