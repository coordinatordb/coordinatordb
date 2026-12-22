-- ordered: true
SELECT region, position_in_region, event_type, id, value
FROM (
    SELECT u.region AS region, e.event_type AS event_type, e.id AS id, e.value AS value,
           row_number() OVER (PARTITION BY u.region ORDER BY e.value DESC, e.id ASC) AS position_in_region
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
) AS ranked_events
WHERE position_in_region <= 3
ORDER BY region, position_in_region
