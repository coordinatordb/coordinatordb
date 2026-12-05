-- ordered: false
SELECT count() AS row_count, avg(value) AS average_value
FROM events
WHERE user_id = 4242
