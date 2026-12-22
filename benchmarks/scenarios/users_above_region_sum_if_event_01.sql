-- ordered: true
SELECT
    region,
    count() AS user_count,
    sum(s01) AS total_s01
FROM (
    SELECT
        u.region AS region,
        totals.s01 AS s01,
        avg(totals.s01) OVER (PARTITION BY u.region) AS reg_avg
    FROM (
        SELECT user_id, sumIf(value, event_type = 'event_01') AS s01
        FROM events
        GROUP BY user_id
    ) AS totals
    INNER JOIN users AS u ON totals.user_id = u.id
) AS ranked
WHERE s01 > reg_avg
GROUP BY region
ORDER BY region ASC
