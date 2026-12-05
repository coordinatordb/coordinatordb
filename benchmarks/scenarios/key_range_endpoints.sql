-- ordered: false
SELECT min(id) AS first_id, max(id) AS last_id
FROM events
WHERE id BETWEEN 1 AND 8192
