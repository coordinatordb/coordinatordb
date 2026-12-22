-- ordered: true
SELECT u.region,
       uniqExact(leftPad(toString(e.user_id % 48), 3, '0')) AS distinct_buckets,
       count() AS cnt
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 300
GROUP BY u.region
ORDER BY u.region ASC
