-- ordered: false
SELECT sum(arrayElement([v01, v04, v07, v10, v13, v16], (id - 1) % 6 + 1)) AS rotated_sum
FROM wide_events
