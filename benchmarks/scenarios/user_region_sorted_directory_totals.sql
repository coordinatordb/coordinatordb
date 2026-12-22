-- ordered: true
SELECT u.region AS region,
       e.user_id AS user_id,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region, e.user_id
ORDER BY region ASC, user_id DESC
