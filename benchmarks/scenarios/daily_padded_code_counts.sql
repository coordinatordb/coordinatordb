-- ordered: true
SELECT day, toStringCutToZero(event_code) AS code, count() AS event_count
FROM (
    SELECT toDate(ts) AS day, toFixedString(event_type, 16) AS event_code
    FROM events
) AS codes
GROUP BY day, event_code
ORDER BY day, code
