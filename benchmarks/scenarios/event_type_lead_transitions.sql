-- ordered: true
SELECT event_type, next_type, count() AS transition_count
FROM (
    SELECT event_type,
           lead(event_type, 1, '') OVER (PARTITION BY user_id ORDER BY ts, id) AS next_type
    FROM events
) AS history
WHERE next_type != ''
GROUP BY event_type, next_type
ORDER BY event_type, next_type
