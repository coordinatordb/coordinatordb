-- ordered: true
SELECT u.region AS region,
       e.user_id AS user_id,
       max(e.value) - min(e.value) AS value_spread,
       count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region, e.user_id
HAVING count() >= 200
ORDER BY value_spread DESC, e.user_id ASC
LIMIT 25
