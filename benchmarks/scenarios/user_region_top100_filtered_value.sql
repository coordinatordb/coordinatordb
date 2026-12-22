-- ordered: true
SELECT e.user_id AS user_id,
       u.region AS region,
       count() AS high_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 800
  AND u.region IN ('us-east', 'eu-west')
GROUP BY e.user_id, u.region
ORDER BY total_value DESC, user_id ASC
LIMIT 100
