-- ordered: true
SELECT id % 32 AS bucket,
       count(*) AS cnt,
       avg(coalesce(
           CASE WHEN v01 < 400 THEN NULL ELSE v01 END,
           CASE WHEN v02 < 400 THEN NULL ELSE v02 END,
           CASE WHEN v03 < 400 THEN NULL ELSE v03 END,
           CASE WHEN v04 < 400 THEN NULL ELSE v04 END,
           v05
       )) AS mean_val
FROM wide_events
GROUP BY bucket
ORDER BY bucket ASC
