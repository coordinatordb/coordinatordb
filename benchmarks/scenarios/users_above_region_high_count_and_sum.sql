-- ordered: true
SELECT
    region,
    count() AS user_count,
    sum(high_sum) AS total_high_sum
FROM (
    SELECT
        u.region AS region,
        totals.high_count AS high_count,
        totals.high_sum AS high_sum,
        avg(totals.high_count) OVER (PARTITION BY u.region) AS region_avg
    FROM (
        SELECT
            user_id,
            countIf(value >= 850.0) AS high_count,
            sumIf(value, value >= 850.0) AS high_sum
        FROM events
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked
WHERE high_count > region_avg
GROUP BY region
ORDER BY region ASC
