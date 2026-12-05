-- ordered: true
SELECT previous_type, event_type, count() AS transition_count
FROM (
    SELECT event_type, lag(event_type, 1, '') OVER (
        PARTITION BY user_id ORDER BY ts, id
    ) AS previous_type
    FROM events
) AS history
WHERE previous_type != ''
GROUP BY previous_type, event_type
ORDER BY previous_type, event_type
