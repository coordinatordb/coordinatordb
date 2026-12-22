-- ordered: true
SELECT
    toString(event_code) AS code,
    bucket,
    count() AS cnt
FROM (
    SELECT toFixedString(event_type, 8) AS event_code, floor(value / 200) AS bucket
    FROM events
) AS t
GROUP BY event_code, bucket
ORDER BY code ASC, bucket ASC
LIMIT 100
