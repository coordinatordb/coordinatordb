-- ordered: true
SELECT toDate(e.ts) AS day,
       u.region AS region,
       count() AS event_count,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE u.id IN (
    SELECT user_id FROM events WHERE value >= 998.0
)
GROUP BY day, u.region
ORDER BY day, region
