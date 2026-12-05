-- ordered: true
SELECT day, sum(event_count) OVER (
    ORDER BY toUInt32(day) RANGE BETWEEN 2 PRECEDING AND CURRENT ROW
) AS events_in_three_days
FROM (
    SELECT toDate(ts) AS day, count() AS event_count
    FROM events
    GROUP BY day
) AS daily_counts
ORDER BY day
