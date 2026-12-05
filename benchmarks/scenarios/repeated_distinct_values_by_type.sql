-- ordered: true
SELECT event_type, uniqExact(value) AS distinct_values
FROM (
    SELECT event_type, value FROM events
    UNION ALL
    SELECT event_type, value FROM events
) AS repeated_events
GROUP BY event_type
ORDER BY event_type
