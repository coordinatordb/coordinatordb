-- ordered: true
SELECT u.region AS region,
       count(DISTINCT toDate(e.ts)) AS active_days,
       count() AS high_events,
       avg(e.value) AS avg_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 750
GROUP BY u.region
ORDER BY region
