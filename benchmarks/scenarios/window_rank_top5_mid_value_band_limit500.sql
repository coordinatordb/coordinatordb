-- ordered: true
SELECT id, user_id, value, value_rank
FROM (
    SELECT id, user_id, value,
           row_number() OVER (PARTITION BY user_id ORDER BY value DESC, id ASC) AS value_rank
    FROM events
    WHERE value >= 400 AND value <= 700
) AS ranked
WHERE value_rank <= 5
ORDER BY user_id ASC, value_rank ASC
LIMIT 500
