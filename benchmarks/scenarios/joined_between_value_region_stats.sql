-- ordered: true
SELECT u.region AS region,
       count() AS event_count,
       avg(e.value) AS avg_value,
       min(e.value) AS min_value,
       max(e.value) AS max_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value BETWEEN 400 AND 600
  AND u.region IN ('region_05', 'region_06', 'region_07')
GROUP BY u.region
ORDER BY region
