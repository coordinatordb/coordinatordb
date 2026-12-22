-- ordered: true
SELECT
    toUInt32(floor(reading / 50)) AS reading_band,
    count() AS reading_count,
    avg(reading) AS average_reading,
    max(reading) AS max_reading
FROM (
    SELECT arrayJoin(arrayFilter(x -> x >= 600, [v01, v02, v03, v04, v05, v06, v07, v08])) AS reading
    FROM wide_events
) AS filtered_readings
GROUP BY reading_band
ORDER BY reading_band
