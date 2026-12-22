-- ordered: true
SELECT u.region AS region,
       sum(DISTINCT toUInt16(floor(e.value))) AS distinct_bucket_sum,
       count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 500
GROUP BY u.region
ORDER BY region
