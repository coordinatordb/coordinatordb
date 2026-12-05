-- ordered: true
SELECT region, count() AS user_count
FROM (
    SELECT u.region AS region, totals.high_count AS high_count,
           avg(totals.high_count) OVER (PARTITION BY u.region) AS region_average
    FROM (
        SELECT user_id, countIf(value >= 901.25) AS high_count
        FROM events
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked_users
WHERE high_count > region_average
GROUP BY region
ORDER BY region
