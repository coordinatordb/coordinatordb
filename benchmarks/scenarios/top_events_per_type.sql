-- ordered: true
SELECT event_type, position_in_type, id, value
FROM (
    SELECT event_type, id, value,
           row_number() OVER (PARTITION BY event_type ORDER BY value DESC, id ASC) AS position_in_type
    FROM events
) AS ranked_events
WHERE position_in_type <= 5
ORDER BY event_type, position_in_type
