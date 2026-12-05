-- ordered: true
SELECT a.event_type AS current_type, b.event_type AS next_type, count() AS pair_count
FROM (
    SELECT id + 1 AS next_id, event_type
    FROM events
) AS a
INNER JOIN events AS b ON a.next_id = b.id
GROUP BY a.event_type, b.event_type
ORDER BY current_type, next_type
