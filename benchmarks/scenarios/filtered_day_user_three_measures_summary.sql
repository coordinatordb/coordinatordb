-- ordered: true
SELECT count() AS user_day_pairs,
       avg(sum_val) AS avg_pair_sum,
       max(sum_val) AS max_pair_sum
FROM (
    SELECT toDate(ts) AS day,
           user_id,
           sum(value) AS sum_val
    FROM events
    WHERE value >= 850
    GROUP BY day, user_id
) AS pairs
