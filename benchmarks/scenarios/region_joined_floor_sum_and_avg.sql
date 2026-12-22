-- ordered: true
SELECT u.region AS region,
       count() AS event_count,
       sum(floor(e.value)) AS sum_floor,
       avg(ceil(e.value)) AS avg_ceil
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY u.region
ORDER BY region
