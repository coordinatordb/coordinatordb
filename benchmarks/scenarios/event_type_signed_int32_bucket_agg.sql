-- ordered: true
SELECT
    event_type,
    CAST(floor(value / 100) AS INTEGER) - 5 AS signed_band,
    count(*) AS cnt,
    sum(value) AS total_val
FROM events
GROUP BY event_type, signed_band
ORDER BY event_type ASC, signed_band ASC
LIMIT 100
