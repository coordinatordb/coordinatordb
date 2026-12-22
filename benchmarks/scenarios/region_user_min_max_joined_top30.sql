-- ordered: true
SELECT u.region AS region,
       e.user_id AS user_id,
       min(e.value) AS min_val,
       max(e.value) AS max_val,
       avg(e.value) AS avg_val
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 600
GROUP BY u.region, e.user_id
ORDER BY max_val DESC, e.user_id ASC
LIMIT 30
