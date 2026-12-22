-- ordered: true
SELECT user_id,
       stddevPop(value) / nullIf(avg(value), 0.0) AS coeff_var,
       count() AS event_count
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
