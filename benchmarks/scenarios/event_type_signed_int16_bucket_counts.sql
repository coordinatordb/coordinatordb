-- ordered: true
SELECT
    event_type,
    toInt16(floor(value / 50)) - 10 AS band,
    count() AS cnt,
    avg(value) AS avg_val
FROM events
GROUP BY event_type, band
ORDER BY event_type ASC, band ASC
LIMIT 100
