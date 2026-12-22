-- ordered: true
SELECT ((id - 1) % 8) + 1 AS slot,
       count() AS row_count,
       sum(v01) AS sum_v01,
       avg(v02) AS avg_v02
FROM wide_events
WHERE v03 >= 400
GROUP BY slot
ORDER BY slot
