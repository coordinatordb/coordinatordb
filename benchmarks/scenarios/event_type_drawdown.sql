-- ordered: true
SELECT event_type, max(peak_value - value) AS largest_drop
FROM (
    SELECT event_type, value, max(value) OVER (
        PARTITION BY event_type ORDER BY ts, id
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS peak_value
    FROM events
) AS history
GROUP BY event_type
ORDER BY event_type
