-- ordered: true
SELECT toUInt32(floor(v01 / 100)) AS reading_bucket, avg(v19) AS mean_last_reading
FROM wide_events
GROUP BY reading_bucket
ORDER BY reading_bucket
