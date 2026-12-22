-- ordered: true
SELECT region, position_in_region, id, value
FROM (
    SELECT u.region AS region, e.id AS id, e.value AS value,
           row_number() OVER (PARTITION BY u.region ORDER BY e.value DESC, e.id ASC) AS position_in_region
    FROM users AS u
    RIGHT JOIN events AS e ON e.user_id = u.id
    WHERE e.value >= 700
) AS ranked_events
WHERE position_in_region <= 3
ORDER BY region, position_in_region
