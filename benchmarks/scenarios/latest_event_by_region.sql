-- ordered: true
SELECT u.region AS region, max(e.ts) AS latest_event
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region
