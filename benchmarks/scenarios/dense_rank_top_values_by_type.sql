-- ordered: true
SELECT event_type, count() AS event_count, avg(value) AS avg_top_value
FROM (
    SELECT event_type, value,
           dense_rank() OVER (PARTITION BY event_type ORDER BY value DESC) AS value_rank
    FROM events
) AS ranked_events
WHERE value_rank <= 5
GROUP BY event_type
ORDER BY event_type
