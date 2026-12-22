-- ordered: true
SELECT u.region AS region,
       toDate(e.ts) AS day,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region, day
ORDER BY region, day
