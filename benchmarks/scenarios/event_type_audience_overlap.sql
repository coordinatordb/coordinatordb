-- ordered: true
WITH audience AS (
    SELECT DISTINCT user_id, event_type
    FROM events
)
SELECT a.event_type AS first_type, b.event_type AS second_type,
       count() AS shared_users
FROM audience AS a
INNER JOIN audience AS b ON a.user_id = b.user_id
WHERE a.event_type < b.event_type
GROUP BY a.event_type, b.event_type
ORDER BY first_type, second_type
