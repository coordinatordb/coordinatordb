-- ordered: true
SELECT toUInt32(floor(reading / 10)) AS value_bucket, count() AS reading_count
FROM (
    SELECT arrayJoin(arrayFilter(x -> x >= 750, [v01, v02, v03, v04, v05])) AS reading
    FROM wide_events
) AS high_readings
GROUP BY value_bucket
ORDER BY value_bucket
