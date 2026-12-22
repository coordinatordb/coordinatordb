-- ordered: true
SELECT id % 16 AS bucket,
       count(*) AS cnt,
       avg(coalesce(
           CASE WHEN v01 < 200 THEN NULL ELSE v01 END,
           CASE WHEN v06 < 200 THEN NULL ELSE v06 END,
           v12
       )) AS avg_fallback
FROM wide_events
WHERE v19 >= 200
GROUP BY bucket
ORDER BY bucket ASC
