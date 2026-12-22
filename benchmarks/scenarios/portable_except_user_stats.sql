-- ordered: false
SELECT count(*) AS user_count, CAST(sum(user_id) AS BIGINT) AS user_id_sum
FROM (
    SELECT user_id FROM events WHERE user_id <= 7000 AND value < 300
    EXCEPT DISTINCT
    SELECT user_id FROM events WHERE user_id >= 4000 AND value >= 200 AND value < 500
) AS selected_users
