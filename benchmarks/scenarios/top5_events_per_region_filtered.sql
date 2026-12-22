-- ordered: true
SELECT region, position_in_region, id, value
FROM (
    SELECT u.region AS region, e.id AS id, e.value AS value,
           row_number() OVER (PARTITION BY u.region ORDER BY e.value DESC, e.id ASC) AS position_in_region
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    WHERE e.value >= 600
) AS ranked_events
WHERE position_in_region <= 5
ORDER BY region, position_in_region
