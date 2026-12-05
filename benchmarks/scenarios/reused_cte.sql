-- ordered: false
WITH user_totals AS (
    SELECT user_id, sum(value) AS total_value
    FROM events
    GROUP BY user_id
)
SELECT 'even' AS cohort, count() AS user_count, coalesce(sum(total_value), 0.0) AS cohort_total
FROM user_totals
WHERE user_id % 2 = 0
UNION ALL
SELECT 'odd' AS cohort, count() AS user_count, coalesce(sum(total_value), 0.0) AS cohort_total
FROM user_totals
WHERE user_id % 2 = 1
