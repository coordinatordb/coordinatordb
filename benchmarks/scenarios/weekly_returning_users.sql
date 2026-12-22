-- ordered: true
WITH active_days AS (
    SELECT DISTINCT user_id, toDate(ts) AS day
    FROM events
)
SELECT a.day AS day, count() AS returning_users
FROM active_days AS a
INNER JOIN active_days AS b
  ON a.user_id = b.user_id AND addDays(a.day, 7) = b.day
GROUP BY a.day
ORDER BY day
