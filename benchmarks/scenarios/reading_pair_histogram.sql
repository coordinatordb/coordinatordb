-- ordered: true
SELECT toUInt32(floor(v01 / 100)) AS first_bucket,
       toUInt32(floor(v10 / 100)) AS tenth_bucket,
       count() AS row_count
FROM wide_events
GROUP BY first_bucket, tenth_bucket
ORDER BY first_bucket, tenth_bucket
