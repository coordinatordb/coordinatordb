-- ordered: true
SELECT id, user_id, value,
       row_number() OVER (PARTITION BY user_id ORDER BY value DESC, id ASC) AS value_rank
FROM events
WHERE user_id >= 9901
ORDER BY user_id DESC, value_rank ASC
LIMIT 1000
