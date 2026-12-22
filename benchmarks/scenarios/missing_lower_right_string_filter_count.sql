-- ordered: true
SELECT count(*) AS cnt
FROM events
WHERE right(lower(event_type), 2) = '99'
