-- ordered: true
SELECT user_id,
       argMin(value, id) AS first_val,
       argMax(value, id) AS last_val,
       argMax(value, id) - argMin(value, id) AS val_delta,
       count() AS cnt
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
