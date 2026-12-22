-- ordered: true
SELECT user_id,
       min(value) AS min_val,
       max(value) AS max_val,
       max(value) - min(value) AS spread,
       avg(value) AS avg_val
FROM events
WHERE value >= 300
GROUP BY user_id
ORDER BY spread DESC, user_id ASC
LIMIT 30
