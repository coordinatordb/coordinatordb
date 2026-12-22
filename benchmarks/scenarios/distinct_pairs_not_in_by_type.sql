-- ordered: true
SELECT event_type, count() AS missing_users
FROM (
    SELECT DISTINCT user_id, event_type
    FROM events
    WHERE ts < toDateTime('2024-01-08 00:00:00')
) AS early_pairs
WHERE (user_id, event_type) NOT IN (
    SELECT user_id, event_type
    FROM events
    WHERE ts >= toDateTime('2024-01-08 00:00:00') AND value >= 950
)
GROUP BY event_type
ORDER BY event_type
