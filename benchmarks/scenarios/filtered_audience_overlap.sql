-- ordered: true
WITH high_audience AS (
    SELECT DISTINCT user_id, event_type
    FROM events
    WHERE value >= 500
)
SELECT a.event_type AS first_type, b.event_type AS second_type,
       count() AS shared_users
FROM high_audience AS a
INNER JOIN high_audience AS b ON a.user_id = b.user_id
WHERE a.event_type < b.event_type
GROUP BY a.event_type, b.event_type
ORDER BY first_type, second_type
