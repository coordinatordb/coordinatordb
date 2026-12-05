-- ordered: false
SELECT sum(arraySum(arrayMap((x, y) -> x * y, [v01, v02, v03], [v04, v05, v06]))) AS product_sum
FROM wide_events
