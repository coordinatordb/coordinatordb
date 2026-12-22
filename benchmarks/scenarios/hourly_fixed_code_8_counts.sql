-- ordered: true
SELECT
    hr,
    toString(event_code) AS code,
    count() AS cnt
FROM (
    SELECT toHour(ts) AS hr, toFixedString(event_type, 8) AS event_code
    FROM events
) AS codes
GROUP BY hr, event_code
ORDER BY hr ASC, code ASC
LIMIT 100
