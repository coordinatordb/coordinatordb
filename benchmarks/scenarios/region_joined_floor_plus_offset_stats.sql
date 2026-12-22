-- ordered: true
SELECT u.region AS region,
       count() AS event_count,
       sum(floor(e.value) + 1.0) AS shifted_floor_sum,
       avg(trunc(e.value)) AS avg_trunc
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 800
  AND u.region IN ('region_01', 'region_02', 'region_03', 'region_04')
GROUP BY u.region
ORDER BY region
