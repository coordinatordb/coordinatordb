-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE startsWith(event_type, 'event_1')
