-- ordered: true
SELECT event_type, count() AS user_count
FROM (
    SELECT DISTINCT user_id, event_type
    FROM events
    WHERE ts < toDateTime('2024-01-15 00:00:00')
) AS first_half_pairs
WHERE (user_id, event_type) NOT IN (
    SELECT user_id, event_type
    FROM events
    WHERE ts >= toDateTime('2024-01-15 00:00:00') AND value >= 950
)
GROUP BY event_type
ORDER BY event_type
