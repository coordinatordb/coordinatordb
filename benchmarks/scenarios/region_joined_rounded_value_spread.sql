-- ordered: true
SELECT u.region AS region,
       min(round(e.value)) AS min_round,
       max(round(e.value)) AS max_round,
       sum(abs(e.value - 500.0)) AS total_dev
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value BETWEEN 250 AND 850
GROUP BY u.region
ORDER BY region
