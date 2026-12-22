-- ordered: true
SELECT day, count() AS tail_count, min(value) AS p95_floor, max(value) AS day_peak
FROM (
    SELECT toDate(ts) AS day, value,
           percent_rank() OVER (PARTITION BY toDate(ts) ORDER BY value) AS day_pct
    FROM events
) AS ranked
WHERE day_pct >= 0.95
GROUP BY day
ORDER BY day
