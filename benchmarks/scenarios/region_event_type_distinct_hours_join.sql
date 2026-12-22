-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count(DISTINCT toHour(e.ts)) AS active_hours,
       count() AS event_count
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
WHERE e.value >= 950
GROUP BY u.region, e.event_type
ORDER BY region, event_type
