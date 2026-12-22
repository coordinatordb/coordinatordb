-- ordered: true
SELECT toUInt32(v01 / 100) AS bucket,
       count() AS row_count,
       avg(v02 - v03) AS avg_diff,
       max(v04) AS max_v04
FROM wide_events
GROUP BY bucket
ORDER BY bucket
