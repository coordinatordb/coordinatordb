-- ordered: true
SELECT u.region,
       count(*) AS cnt,
       sum(coalesce(
           CASE WHEN e.value >= 150 THEN e.value END,
           150.0
       )) AS floored_sum
FROM events e
INNER JOIN users u ON e.user_id = u.id
GROUP BY u.region
ORDER BY u.region ASC
