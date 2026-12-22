-- ordered: true
SELECT id, user_id, event_type, value
FROM events
WHERE event_type IN ('event_02', 'event_09') AND value >= 700
ORDER BY value DESC, id ASC
