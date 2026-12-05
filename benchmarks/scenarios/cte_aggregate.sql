-- ordered: false
WITH user_totals AS (
    SELECT user_id, sum(value) AS total_value
    FROM events
    GROUP BY user_id
)
SELECT count() AS user_count, avg(total_value) AS average_total
FROM user_totals
