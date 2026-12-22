-- ordered: true
SELECT user_id, max(value) - min(value) AS val_spread, sum(value) / count(*) AS mean_val, count(*) AS cnt
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 150
