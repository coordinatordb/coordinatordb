-- ordered: true
SELECT day, argMax(region, (event_count, region)) AS busiest_region,
       max(event_count) AS peak_count
FROM (
    SELECT toDate(e.ts) AS day, u.region AS region, count() AS event_count
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    GROUP BY day, u.region
) AS regional_counts
GROUP BY day
ORDER BY day
