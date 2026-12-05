-- ordered: true
SELECT toDayOfWeek(ts) AS weekday, count() AS event_count
FROM events
GROUP BY weekday
ORDER BY weekday
