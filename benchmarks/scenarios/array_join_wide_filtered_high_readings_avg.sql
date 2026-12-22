-- ordered: true
SELECT toUInt32(floor(reading / 50)) AS bucket, count() AS cnt, avg(reading) AS avg_reading
FROM (
    SELECT arrayJoin(arrayFilter(x -> x >= 800, [v01, v02, v03, v04, v05, v06])) AS reading
    FROM wide_events
) AS high_readings
GROUP BY bucket
ORDER BY bucket ASC
