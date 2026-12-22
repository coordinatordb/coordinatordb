-- ordered: true
SELECT u.region AS region, e.user_id AS user_id, count(DISTINCT toDate(e.ts)) AS active_days, sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 500
GROUP BY u.region, e.user_id
ORDER BY active_days DESC, total_value DESC, e.user_id ASC
LIMIT 30
