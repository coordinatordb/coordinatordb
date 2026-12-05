-- ordered: false
SELECT avg(arraySum(arraySlice(arrayReverseSort([v01, v06, v12, v19]), 1, 2))) AS mean_top_two_sum
FROM wide_events
