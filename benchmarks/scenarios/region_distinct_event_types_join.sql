-- ordered: true
SELECT u.region, count(DISTINCT e.event_type) AS types, count(*) AS cnt
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 300
GROUP BY u.region
ORDER BY u.region ASC
