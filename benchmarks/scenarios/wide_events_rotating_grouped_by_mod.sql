-- ordered: true
SELECT id % 8 AS shard,
       sum(arrayElement([v01, v05, v09, v13], (id - 1) % 4 + 1)) AS shard_rotated_sum,
       avg(arrayElement([v02, v06, v10, v14], (id - 1) % 4 + 1)) AS shard_rotated_avg
FROM wide_events
GROUP BY shard
ORDER BY shard
