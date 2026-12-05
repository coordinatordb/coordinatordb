-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE user_id NOT IN (
    SELECT id FROM users WHERE region IN ('region_03', 'region_07', 'region_11')
)
