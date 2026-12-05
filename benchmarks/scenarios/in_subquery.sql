-- ordered: false
SELECT count() AS row_count, avg(value) AS average_value
FROM events
WHERE user_id IN (SELECT id FROM users WHERE region = 'region_03')
