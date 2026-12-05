-- ordered: false
SELECT count() AS user_count
FROM (
    SELECT user_id FROM events WHERE ts < toDateTime('2024-01-08 00:00:00')
    EXCEPT DISTINCT
    SELECT user_id FROM events WHERE ts >= toDateTime('2024-01-08 00:00:00') AND value >= 980
) AS missing_users
