-- ordered: true
SELECT
    user_id,
    countIf(value >= 900.0) AS c900,
    countIf(value >= 950.0) AS c950,
    countIf(value < 100.0) AS c100
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
