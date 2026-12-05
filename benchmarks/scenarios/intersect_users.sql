-- ordered: false
SELECT count() AS user_count, coalesce(sum(user_id), 0) AS user_id_sum
FROM (
    SELECT user_id FROM events WHERE value < 100
    INTERSECT DISTINCT
    SELECT user_id FROM events WHERE value >= 300 AND value < 308
) AS selected_users
