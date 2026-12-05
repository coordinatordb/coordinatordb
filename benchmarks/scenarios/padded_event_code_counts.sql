-- ordered: true
SELECT toStringCutToZero(event_code) AS code, count() AS event_count
FROM (
    SELECT toFixedString(event_type, 16) AS event_code
    FROM events
) AS codes
GROUP BY event_code
ORDER BY code
