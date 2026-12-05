-- ordered: false
SELECT count() AS user_count
FROM users
WHERE region NOT IN ('region_00', 'region_04', 'region_08')
