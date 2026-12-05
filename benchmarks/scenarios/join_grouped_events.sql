-- ordered: true
SELECT u.region AS region, count() AS user_count, sum(t.event_count) AS event_count,
       sum(t.total_value) AS total_value
FROM (
    SELECT user_id, count() AS event_count, sum(value) AS total_value
    FROM events
    GROUP BY user_id
) AS t
INNER JOIN users AS u ON t.user_id = u.id
GROUP BY u.region
ORDER BY region
