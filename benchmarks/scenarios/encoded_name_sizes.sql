-- ordered: true
SELECT region, sum(length(base64Encode(name))) AS encoded_bytes
FROM users
GROUP BY region
ORDER BY region
