-- ordered: true
SELECT user_id,
       count() AS event_count,
       avg(value) AS avg_value,
       max(value) AS peak_value
FROM events
GROUP BY user_id
ORDER BY user_id
LIMIT 200
