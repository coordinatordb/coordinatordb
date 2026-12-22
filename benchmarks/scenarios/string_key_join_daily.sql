-- ordered: true
SELECT toDate(e.ts) AS day, u.region AS region, count() AS event_count, sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON concat('user_', toString(e.user_id)) = u.name
GROUP BY day, u.region
ORDER BY day, region
