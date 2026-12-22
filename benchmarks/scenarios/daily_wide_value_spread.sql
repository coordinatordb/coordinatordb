-- ordered: true
SELECT toDate(e.ts) AS day,
       count() AS row_count,
       avg(abs(e.value - w.v05)) AS mean_v05_gap,
       sum(e.value * w.v10) AS weighted_total
FROM events AS e
INNER JOIN wide_events AS w ON e.id = w.id
GROUP BY day
ORDER BY day
