-- ordered: true
SELECT id % 16 AS bucket, count(*) AS cnt, sum(v05) AS sum_v05, avg(v10) AS avg_v10
FROM (
    SELECT id, v05, v10 FROM wide_events WHERE v01 < 100
    UNION ALL
    SELECT id, v05, v10 FROM wide_events WHERE v01 >= 450 AND v01 < 550
    UNION ALL
    SELECT id, v05, v10 FROM wide_events WHERE v01 >= 900
) AS t
GROUP BY bucket
ORDER BY bucket ASC
