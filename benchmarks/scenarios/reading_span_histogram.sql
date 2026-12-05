-- ordered: true
SELECT toUInt32(floor((greatest(v01, v07, v19) - least(v01, v07, v19)) / 100)) AS span_bucket,
       count() AS row_count
FROM wide_events
GROUP BY span_bucket
ORDER BY span_bucket
