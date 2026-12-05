-- ordered: true
SELECT id, user_id, value,
       row_number() OVER (PARTITION BY user_id ORDER BY value DESC, id ASC) AS value_rank
FROM events
WHERE user_id <= 100
ORDER BY user_id, value_rank
LIMIT 1000
