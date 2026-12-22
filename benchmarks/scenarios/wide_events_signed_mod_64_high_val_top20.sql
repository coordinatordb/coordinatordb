-- ordered: true
SELECT ((id - 1) % 64) + 1 AS slot,
       count() AS row_count,
       avg(v01) AS avg_v01,
       sum(v02) AS sum_v02
FROM wide_events
WHERE v01 >= 600
GROUP BY slot
ORDER BY row_count DESC, slot ASC
LIMIT 20
