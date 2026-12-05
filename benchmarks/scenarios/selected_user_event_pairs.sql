-- ordered: true
SELECT user_id, event_type, count() AS event_count
FROM events
WHERE (user_id, event_type) IN ((18, 'event_07'), (4849, 'event_06'), (9680, 'event_05'))
GROUP BY user_id, event_type
ORDER BY user_id, event_type
