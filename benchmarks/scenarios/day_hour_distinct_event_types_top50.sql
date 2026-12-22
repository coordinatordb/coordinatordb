-- ordered: true
SELECT toDate(ts) AS day, toHour(ts) AS hr, count(DISTINCT event_type) AS types, count(*) AS cnt
FROM events
WHERE value >= 300
GROUP BY day, hr
ORDER BY day ASC, hr ASC
LIMIT 50
