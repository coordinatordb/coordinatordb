-- ordered: true
SELECT toInt32(v01 * 0.02) AS bucket,
       count() AS row_count,
       avg(v05) AS avg_v05,
       sum(v06) AS sum_v06
FROM wide_events
WHERE v02 >= 200
GROUP BY bucket
ORDER BY bucket
