-- ordered: true
SELECT u.region AS region,
       argMin(u.name, (e.ts, e.id)) AS first_user_name,
       argMax(u.name, (e.ts, e.id)) AS last_user_name
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region
ORDER BY region
