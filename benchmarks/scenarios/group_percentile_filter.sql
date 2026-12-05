-- ordered: true
SELECT event_type, count() AS event_count, min(value) AS lowest_selected_value
FROM (
    SELECT event_type, value, percent_rank() OVER (PARTITION BY event_type ORDER BY value) AS value_percentile
    FROM events
) AS ranked_events
WHERE value_percentile >= 0.9
GROUP BY event_type
ORDER BY event_type
