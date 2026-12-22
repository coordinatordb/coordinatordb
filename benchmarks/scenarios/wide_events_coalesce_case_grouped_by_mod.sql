-- ordered: true
SELECT id % 16 AS shard,
       avg(coalesce(
           CASE WHEN v01 < 200 THEN NULL ELSE v01 END,
           CASE WHEN v02 < 200 THEN NULL ELSE v02 END,
           v03
       )) AS avg_fallback,
       sum(coalesce(
           CASE WHEN v04 < 250 THEN NULL ELSE v04 END,
           v05
       )) AS sum_fallback
FROM wide_events
GROUP BY shard
ORDER BY shard
