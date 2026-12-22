-- ordered: false
SELECT count() AS qualifying_pairs,
       sum(total_val) AS sum_val
FROM (
    SELECT user_id,
           toDate(ts) AS day,
           sum(value) AS total_val
    FROM events
    WHERE value >= 600
    GROUP BY user_id, day
    HAVING count() >= 4
) AS ud
