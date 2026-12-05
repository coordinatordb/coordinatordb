-- ordered: true
SELECT toMinute(ts) AS minute_of_hour, count() AS event_count
FROM events
GROUP BY minute_of_hour
ORDER BY minute_of_hour
