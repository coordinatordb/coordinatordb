-- ordered: true
SELECT event_type, argMax(day, (event_count, day)) AS busiest_day, max(event_count) AS peak_count
FROM (
    SELECT event_type, toDate(ts) AS day, count() AS event_count
    FROM events
    GROUP BY event_type, day
) AS daily_counts
GROUP BY event_type
ORDER BY event_type
