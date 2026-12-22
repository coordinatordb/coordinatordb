-- ordered: true
SELECT
    region,
    count() AS user_count,
    sum(hi_cnt) AS hi_total,
    sum(lo_cnt) AS lo_total
FROM (
    SELECT
        u.region AS region,
        totals.hi_cnt AS hi_cnt,
        totals.lo_cnt AS lo_cnt,
        avg(totals.hi_cnt) OVER (PARTITION BY u.region) AS reg_avg
    FROM (
        SELECT
            user_id,
            countIf(value >= 900.0) AS hi_cnt,
            countIf(value < 100.0) AS lo_cnt
        FROM events
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked
WHERE hi_cnt > reg_avg
GROUP BY region
ORDER BY region ASC
