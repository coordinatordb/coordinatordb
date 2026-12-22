-- ordered: true
SELECT toDate(ts) AS day, count(*) AS cnt, sum(value) AS total_value
FROM events
WHERE event_type = 'event_00'
   OR event_type = 'event_05'
   OR event_type = 'event_10'
   OR event_type = 'event_15'
GROUP BY day
ORDER BY day ASC
LIMIT 30
