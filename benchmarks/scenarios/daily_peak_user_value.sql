-- ordered: true
SELECT toDate(ts) AS day,
       argMax(user_id, (value, id)) AS top_user_id,
       max(value) AS peak_value
FROM events
GROUP BY day
ORDER BY day
