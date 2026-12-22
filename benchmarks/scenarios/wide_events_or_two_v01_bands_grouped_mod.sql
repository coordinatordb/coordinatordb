-- ordered: true
SELECT id % 16 AS bucket, count(*) AS cnt, avg(v05) AS avg_v05, sum(v10) AS sum_v10
FROM wide_events
WHERE v01 < 100 OR v01 >= 900
GROUP BY bucket
ORDER BY bucket ASC
