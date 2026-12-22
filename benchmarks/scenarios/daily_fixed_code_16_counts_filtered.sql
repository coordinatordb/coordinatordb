-- ordered: true
SELECT
    day,
    toStringCutToZero(event_code) AS code,
    count() AS cnt,
    sum(value) AS total_val
FROM (
    SELECT toDate(ts) AS day, toFixedString(event_type, 16) AS event_code, value
    FROM events
    WHERE value >= 300
) AS codes
GROUP BY day, event_code
ORDER BY day ASC, code ASC
LIMIT 100
