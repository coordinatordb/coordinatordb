-- ordered: true
WITH medians AS (
    SELECT toDate(ts) AS day, quantileExact(0.5)(value) AS median_value
    FROM events
    GROUP BY day
)
SELECT m.day AS day,
       quantileExact(0.5)(abs(e.value - m.median_value)) AS median_deviation
FROM events AS e
INNER JOIN medians AS m ON toDate(e.ts) = m.day
GROUP BY m.day
ORDER BY day
