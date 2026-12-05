-- ordered: true
SELECT u.region AS region, uniqExact(e.user_id) AS active_users
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 990
GROUP BY u.region
ORDER BY u.region
