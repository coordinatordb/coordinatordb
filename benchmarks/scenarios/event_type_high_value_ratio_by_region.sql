-- ordered: true
SELECT u.region AS region,
       e.event_type AS event_type,
       count() AS total_events,
       sum(CASE WHEN e.value >= 900 THEN 1 ELSE 0 END) AS high_events,
       avg(e.value) AS avg_value
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
GROUP BY u.region, e.event_type
ORDER BY region, event_type
