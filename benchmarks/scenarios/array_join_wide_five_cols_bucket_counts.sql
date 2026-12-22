-- ordered: true
SELECT toUInt32(floor(reading / 100)) AS bucket, count() AS cnt
FROM (
    SELECT arrayJoin([v01, v02, v03, v04, v05]) AS reading
    FROM wide_events
) AS readings
GROUP BY bucket
ORDER BY bucket ASC
