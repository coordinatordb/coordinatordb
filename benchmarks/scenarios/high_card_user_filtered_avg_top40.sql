-- ordered: true
SELECT user_id,
       count() AS event_count,
       avg(value) AS avg_val,
       sum(value) AS total_value
FROM events
WHERE value BETWEEN 600 AND 950
GROUP BY user_id
ORDER BY avg_val DESC, user_id ASC
LIMIT 40
