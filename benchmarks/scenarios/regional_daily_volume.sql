-- ordered: true
SELECT toDate(e.ts) AS day, u.region AS region, count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY day, u.region
ORDER BY day, region
