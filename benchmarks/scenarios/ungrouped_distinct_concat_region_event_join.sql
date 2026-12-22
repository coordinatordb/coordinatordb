-- ordered: false
SELECT count(DISTINCT concat(u.region, '-', e.event_type)) AS distinct_pairs
FROM events e
INNER JOIN users u ON e.user_id = u.id
WHERE e.value >= 500
