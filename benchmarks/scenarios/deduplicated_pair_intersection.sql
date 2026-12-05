-- ordered: true
SELECT event_type, count() AS user_count
FROM (
    SELECT DISTINCT user_id, event_type FROM events WHERE ts < toDateTime('2024-01-08 00:00:00')
    INTERSECT DISTINCT
    SELECT DISTINCT user_id, event_type FROM events WHERE ts >= toDateTime('2024-01-08 00:00:00') AND value >= 980
) AS common_pairs
GROUP BY event_type
ORDER BY event_type
