-- ordered: true
SELECT u.region, count(*) AS cnt, sum(e.value) AS total_value
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.event_type = 'event_02' OR e.event_type = 'event_08' OR e.event_type = 'event_14'
GROUP BY u.region
ORDER BY u.region ASC
