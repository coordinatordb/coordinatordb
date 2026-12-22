-- ordered: true
SELECT toDate(e.ts) AS day, u.region AS region,
       count() AS event_count,
       sum(e.value) AS total_value
FROM users AS u
INNER JOIN events AS e ON u.id = e.user_id
GROUP BY day, u.region
ORDER BY day, region
