-- ordered: true
SELECT
    count() AS user_count,
    min(user_id) AS min_user_id,
    max(user_id) AS max_user_id,
    sum(user_id) AS user_id_sum
FROM (
    SELECT user_id FROM events WHERE value >= 200 AND value < 600
    EXCEPT DISTINCT
    SELECT user_id FROM events WHERE value >= 900 AND value < 920
) AS filtered_users
