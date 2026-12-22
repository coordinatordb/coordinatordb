-- ordered: true
SELECT u.region, e.user_id, count(DISTINCT lower(e.event_type)) AS types, count(*) AS cnt
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 700
GROUP BY u.region, e.user_id
ORDER BY types DESC, cnt DESC, e.user_id ASC
LIMIT 20
