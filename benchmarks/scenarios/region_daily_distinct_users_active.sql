-- ordered: true
SELECT toDate(e.ts) AS day,
       u.region AS region,
       count(DISTINCT e.user_id) AS unique_users,
       count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 900
GROUP BY day, u.region
ORDER BY day, region
