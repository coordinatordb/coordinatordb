-- ordered: true
SELECT
    region,
    count(*) AS user_count,
    sum(high_cnt) AS sum_high_cnt
FROM (
    SELECT
        u.region AS region,
        totals.high_cnt AS high_cnt,
        avg(totals.high_cnt) OVER (PARTITION BY u.region) AS region_avg
    FROM (
        SELECT user_id, count(*) AS high_cnt
        FROM events
        WHERE value >= 800
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked
WHERE high_cnt > region_avg
GROUP BY region
ORDER BY region ASC
