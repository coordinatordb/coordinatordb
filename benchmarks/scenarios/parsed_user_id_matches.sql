-- ordered: false
SELECT count() AS matching_users
FROM users
WHERE toUInt64(substring(name, 6)) = id
