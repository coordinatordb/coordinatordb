-- ordered: true
SELECT user_id,
       toDate(ts) AS day,
       count() AS cnt,
       avg(value) AS avg_val
FROM events
WHERE value BETWEEN 400 AND 700
GROUP BY user_id, day
ORDER BY avg_val DESC, user_id ASC, day ASC
LIMIT 40
