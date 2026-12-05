-- ordered: false
SELECT count() AS event_count
FROM events
WHERE positionCaseInsensitive(event_type, 'T_3') > 0
