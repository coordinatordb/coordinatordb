-- ordered: true
SELECT ch, count(*) AS cnt, min(v) AS min_v, max(v) AS max_v, avg(v) AS avg_v
FROM (
    SELECT 'v01' AS ch, v01 AS v FROM wide_events WHERE v01 >= 200
    UNION ALL
    SELECT 'v06' AS ch, v06 AS v FROM wide_events WHERE v06 >= 200
    UNION ALL
    SELECT 'v12' AS ch, v12 AS v FROM wide_events WHERE v12 >= 200
    UNION ALL
    SELECT 'v19' AS ch, v19 AS v FROM wide_events WHERE v19 >= 200
) AS s
GROUP BY ch
ORDER BY ch
