-- ordered: false
SELECT min(ts) AS first_event, max(ts) AS last_event
FROM events
