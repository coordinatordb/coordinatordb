-- ordered: true
SELECT u.region AS region,
       e.user_id AS user_id,
       count() AS high_events,
       avg(e.value) AS avg_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 900
GROUP BY u.region, e.user_id
HAVING count() >= 10
ORDER BY avg_value DESC, user_id ASC
LIMIT 50
