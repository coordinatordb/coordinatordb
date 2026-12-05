-- ordered: false
SELECT count() AS user_count
FROM users
WHERE startsWith(concat(region, '/', name), 'region_03/user_2')
