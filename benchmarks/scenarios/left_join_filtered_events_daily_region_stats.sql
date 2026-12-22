-- ordered: true
SELECT toDate(e.ts) AS day,
       u.region AS region,
       count() AS row_count,
       sum(e.value) AS total_value
FROM events AS e
LEFT JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY day, u.region
ORDER BY day, region
