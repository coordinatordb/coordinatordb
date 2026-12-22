-- ordered: true
SELECT u.region AS region,
       count(DISTINCT toUInt16(floor(e.value))) AS unique_buckets,
       sum(DISTINCT toUInt16(floor(e.value))) AS sum_buckets,
       sum(e.value) AS total_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value BETWEEN 600 AND 900
GROUP BY u.region
ORDER BY region
