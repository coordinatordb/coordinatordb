-- ordered: true
SELECT e.event_type, count(DISTINCT concat(u.region, ':', e.event_type)) AS pairs, count(*) AS cnt
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 400
GROUP BY e.event_type
ORDER BY e.event_type ASC
