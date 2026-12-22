-- ordered: true
SELECT u.region AS region,
       count() AS event_count,
       avg(coalesce(CASE WHEN e.value < 250 THEN NULL ELSE e.value END, 250.0)) AS avg_clamped
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 100
GROUP BY u.region
ORDER BY region
