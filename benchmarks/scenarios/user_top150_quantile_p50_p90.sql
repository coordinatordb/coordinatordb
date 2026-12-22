-- ordered: true
SELECT user_id,
       quantileExact(0.5)(value) AS p50,
       quantileExact(0.9)(value) AS p90,
       count() AS cnt
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 150
