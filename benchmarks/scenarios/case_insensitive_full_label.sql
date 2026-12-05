-- ordered: false
SELECT count() AS event_count
FROM events
WHERE positionCaseInsensitive(event_type, 'EVENT_07') > 0
