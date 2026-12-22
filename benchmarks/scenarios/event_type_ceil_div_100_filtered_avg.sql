-- ordered: true
SELECT
    event_type,
    ceil(value / 100) AS decile,
    count(*) AS cnt,
    avg(value) AS avg_val
FROM events
WHERE value >= 200
GROUP BY event_type, decile
ORDER BY event_type ASC, decile ASC
LIMIT 100
