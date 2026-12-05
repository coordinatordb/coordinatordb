-- ordered: false
SELECT count() AS event_count
FROM events
WHERE positionCaseInsensitive(event_type, 'EVENT_0X') > 0
