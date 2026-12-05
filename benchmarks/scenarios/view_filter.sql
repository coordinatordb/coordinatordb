-- ordered: false
SELECT count() AS row_count, avg(value) AS average_value
FROM events_view
WHERE id >= 100 AND id < 10100 AND user_id = 4242
