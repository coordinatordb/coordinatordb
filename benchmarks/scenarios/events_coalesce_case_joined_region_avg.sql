-- ordered: true
SELECT u.region,
       count(*) AS cnt,
       avg(coalesce(
           CASE WHEN e.value < 100 THEN NULL ELSE e.value END,
           100.0
       )) AS avg_clamped
FROM events e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
