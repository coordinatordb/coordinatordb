-- ordered: true
SELECT substring(name, 6, 1) AS first_digit, count() AS user_count
FROM users
GROUP BY first_digit
ORDER BY first_digit
