-- ordered: true
SELECT event_type, count() AS event_count, max(value) AS highest_selected_value
FROM (
    SELECT event_type, value, dense_rank() OVER (PARTITION BY event_type ORDER BY value) AS value_rank
    FROM events
) AS ranked_events
WHERE value_rank <= 5000
GROUP BY event_type
ORDER BY event_type
