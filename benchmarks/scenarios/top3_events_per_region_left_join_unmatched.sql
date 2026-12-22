-- ordered: true
SELECT CASE WHEN region IS NULL OR region = '' THEN '__missing__' ELSE region END AS region_label,
       position_in_region,
       id,
       value
FROM (
    SELECT u.region AS region, e.id AS id, e.value AS value,
           row_number() OVER (PARTITION BY u.region ORDER BY e.value DESC, e.id ASC) AS position_in_region
    FROM events AS e
    LEFT JOIN (
        SELECT id, region
        FROM users
        WHERE id <= 5000
    ) AS u ON e.user_id = u.id
    WHERE e.value >= 750
) AS ranked_events
WHERE position_in_region <= 3
ORDER BY region_label, position_in_region
