-- ordered: true
SELECT count(*) AS cnt
FROM events
WHERE value >= 500 AND event_type LIKE '%37'
