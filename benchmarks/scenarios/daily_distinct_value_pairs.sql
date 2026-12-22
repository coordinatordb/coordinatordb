-- ordered: true
SELECT day, count() AS distinct_values
FROM (
    SELECT DISTINCT toDate(ts) AS day, value
    FROM events
) AS day_values
GROUP BY day
ORDER BY day
