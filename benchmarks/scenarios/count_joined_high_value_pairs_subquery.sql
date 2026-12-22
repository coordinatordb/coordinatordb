-- ordered: true
SELECT count() AS qualified_pairs
FROM (
    SELECT u.region AS region, e.event_type AS event_type
    FROM events AS e
    INNER JOIN users AS u ON e.user_id = u.id
    WHERE e.value >= 900
    GROUP BY u.region, e.event_type
    HAVING sum(e.value) > 50000
) AS pairs
