-- ordered: true
SELECT toDayOfWeek(ts) AS weekday,
       toHour(ts) AS hour_of_day,
       count() AS event_count,
       avg(value) AS avg_value
FROM events
GROUP BY weekday, hour_of_day
ORDER BY weekday, hour_of_day
