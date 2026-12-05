-- ordered: false
SELECT count() AS user_count
FROM users
WHERE toString(id) = reverse(toString(id))
