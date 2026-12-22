-- ordered: true
SELECT u.region AS region,
       e.user_id AS user_id,
       sumIf(e.value, e.value >= 900) / nullIf(sum(e.value), 0.0) AS high_share
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region, e.user_id
ORDER BY e.user_id ASC
LIMIT 30
