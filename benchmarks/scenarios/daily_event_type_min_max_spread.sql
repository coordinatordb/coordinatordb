-- ordered: true
SELECT toDate(ts) AS day,
       event_type,
       min(value) AS min_val,
       max(value) AS max_val,
       max(value) - min(value) AS spread
FROM events
WHERE value BETWEEN 100 AND 900
GROUP BY day, event_type
ORDER BY day, event_type
