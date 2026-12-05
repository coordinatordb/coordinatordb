-- ordered: false
SELECT coalesce(sum(value), 0.0) AS total_value
FROM events
WHERE endsWith(event_type, '7')
