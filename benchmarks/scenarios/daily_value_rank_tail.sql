-- ordered: true
SELECT day, count() AS tail_count, min(value) AS top10_floor, avg(value) AS top10_avg
FROM (
    SELECT toDate(ts) AS day, value,
           rank() OVER (PARTITION BY toDate(ts) ORDER BY value DESC) AS value_rank
    FROM events
) AS ranked
WHERE value_rank <= 10
GROUP BY day
ORDER BY day
