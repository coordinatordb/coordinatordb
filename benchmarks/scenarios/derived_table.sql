-- ordered: false
SELECT count() AS row_count, avg(value) AS average_value
FROM (SELECT id, user_id, value FROM events WHERE id >= 10000) AS filtered
WHERE user_id = 4242
