-- ordered: true
SELECT
    region,
    count(*) AS user_count,
    sum(total_score) AS region_top_sum
FROM (
    SELECT
        u.region AS region,
        totals.total_score AS total_score,
        avg(totals.total_score) OVER (PARTITION BY u.region) AS region_avg
    FROM (
        SELECT user_id, sum(id % 997) AS total_score
        FROM events
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked
WHERE total_score > region_avg
GROUP BY region
ORDER BY region ASC
