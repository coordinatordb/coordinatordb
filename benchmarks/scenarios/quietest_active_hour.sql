-- ordered: true
SELECT day, argMin(hour_of_day, (event_count, hour_of_day)) AS quietest_hour,
       min(event_count) AS lowest_count
FROM (
    SELECT toDate(ts) AS day, toHour(ts) AS hour_of_day, count() AS event_count
    FROM events
    GROUP BY day, hour_of_day
) AS active_hours
GROUP BY day
ORDER BY day
