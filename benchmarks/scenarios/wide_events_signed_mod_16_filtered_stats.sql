-- ordered: true
SELECT ((id - 1) % 16) + 1 AS slot,
       count() AS row_count,
       sum(v01) AS sum_v01,
       max(v02) AS max_v02,
       min(v03) AS min_v03
FROM wide_events
WHERE v04 >= 500
GROUP BY slot
ORDER BY slot
