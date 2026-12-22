-- ordered: true
SELECT user_id, id, value
FROM (
    SELECT user_id, id, value,
           row_number() OVER (PARTITION BY user_id ORDER BY value DESC, id ASC) AS rn
    FROM events
    WHERE user_id <= 200
) AS ranked
WHERE rn = 2
ORDER BY user_id ASC
LIMIT 100
