-- ordered: true
SELECT toUInt32(v01 / 50) AS bucket,
       count() AS row_count,
       sum(v02) AS sum_v02,
       min(v03) AS min_v03,
       max(v04) AS max_v04
FROM wide_events
GROUP BY bucket
ORDER BY bucket
