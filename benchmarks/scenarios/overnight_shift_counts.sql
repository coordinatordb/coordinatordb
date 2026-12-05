-- ordered: true
SELECT toDate(ts - INTERVAL 6 HOUR) AS shift_day, count() AS event_count
FROM events
WHERE toHour(ts) >= 22 OR toHour(ts) < 6
GROUP BY shift_day
ORDER BY shift_day
