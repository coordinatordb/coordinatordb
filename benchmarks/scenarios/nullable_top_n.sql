-- ordered: true
SELECT id, user_id, CASE WHEN id % 512 = 0 THEN NULL ELSE value END AS order_value
FROM events
ORDER BY order_value DESC NULLS FIRST, id ASC
LIMIT 3000
