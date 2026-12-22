-- ordered: true
SELECT user_id,
       toDate(ts) AS day,
       avg(value) AS avg_val,
       max(value) - min(value) AS value_spread
FROM events
WHERE value >= 750
GROUP BY user_id, day
HAVING count() >= 2
ORDER BY value_spread DESC, user_id ASC, day ASC
LIMIT 25
