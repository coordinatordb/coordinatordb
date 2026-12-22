-- ordered: true
SELECT user_id,
       countIf(value < 250) AS q1,
       countIf(value >= 250 AND value < 500) AS q2,
       countIf(value >= 500 AND value < 750) AS q3,
       countIf(value >= 750) AS q4
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 200
