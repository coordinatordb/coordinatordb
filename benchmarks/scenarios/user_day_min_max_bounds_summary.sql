-- ordered: true
SELECT count() AS pair_count,
       avg(lo) AS avg_min,
       avg(hi) AS avg_max,
       max(hi - lo) AS max_spread
FROM (
    SELECT user_id,
           toDate(ts) AS day,
           min(value) AS lo,
           max(value) AS hi
    FROM events
    WHERE value >= 700
    GROUP BY user_id, day
) AS bounds
