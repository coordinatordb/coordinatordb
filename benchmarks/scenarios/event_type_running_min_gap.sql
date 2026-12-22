-- ordered: true
SELECT event_type, max(value - trough_value) AS largest_rally
FROM (
    SELECT event_type, value, min(value) OVER (
        PARTITION BY event_type ORDER BY ts, id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS trough_value
    FROM events
) AS history
GROUP BY event_type
ORDER BY event_type
