-- ordered: true
SELECT e.event_type AS event_type, count() AS user_count
FROM (
    SELECT DISTINCT user_id, event_type FROM events WHERE ts < toDateTime('2024-01-08 00:00:00')
) AS e
LEFT SEMI JOIN (
    SELECT user_id, event_type FROM events WHERE ts >= toDateTime('2024-01-08 00:00:00') AND value >= 980
) AS m ON e.user_id = m.user_id AND e.event_type = m.event_type
GROUP BY e.event_type
ORDER BY event_type
