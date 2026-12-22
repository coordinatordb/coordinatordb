-- ordered: true
WITH active_days AS (
    SELECT DISTINCT user_id, toDate(ts) AS day
    FROM events
)
SELECT a.day AS day,
       count() AS active_users,
       countIf(b.user_id > 0) AS returning_users
FROM active_days AS a
LEFT JOIN active_days AS b
  ON a.user_id = b.user_id AND addDays(a.day, 3) = b.day
GROUP BY a.day
ORDER BY day
