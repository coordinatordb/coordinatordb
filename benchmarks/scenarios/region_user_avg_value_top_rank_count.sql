-- ordered: true
SELECT
    region,
    count(*) AS user_count,
    max(mid_cnt) AS peak_user_cnt
FROM (
    SELECT
        u.region AS region,
        totals.mid_cnt AS mid_cnt,
        avg(totals.mid_cnt) OVER (PARTITION BY u.region) AS region_mean
    FROM (
        SELECT user_id, count(*) AS mid_cnt
        FROM events
        WHERE value >= 650
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked
WHERE mid_cnt > region_mean
GROUP BY region
ORDER BY region ASC
