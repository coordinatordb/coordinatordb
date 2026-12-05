-- ordered: false
SELECT count() AS returning_users
FROM (
    SELECT user_id FROM events
    WHERE ts >= toDateTime('2024-01-01 00:00:00') AND ts < toDateTime('2024-01-08 00:00:00')
    INTERSECT DISTINCT
    SELECT user_id FROM events
    WHERE ts >= toDateTime('2024-01-08 00:00:00') AND ts < toDateTime('2024-01-15 00:00:00')
) AS repeat_users
