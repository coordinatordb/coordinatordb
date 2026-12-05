-- ordered: false
SELECT count() AS event_count
FROM events
WHERE startsWith(event_type, 'event_1') OR endsWith(event_type, '3')
