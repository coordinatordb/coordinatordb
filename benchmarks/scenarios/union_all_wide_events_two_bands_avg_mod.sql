-- ordered: true
SELECT id % 16 AS bucket, count(*) AS cnt, avg(v05) AS avg_v05
FROM (
    SELECT id, v05 FROM wide_events WHERE v01 < 100
    UNION ALL
    SELECT id, v05 FROM wide_events WHERE v01 >= 900
) AS t
GROUP BY bucket
ORDER BY bucket ASC
