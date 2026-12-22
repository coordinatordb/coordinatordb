-- ordered: true
SELECT
    event_type,
    floor(value / 250) AS quartile,
    count(*) AS cnt,
    sum(value) AS total_val
FROM events
WHERE value >= 100
GROUP BY event_type, quartile
ORDER BY event_type ASC, quartile ASC
LIMIT 100
