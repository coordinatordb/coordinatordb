-- ordered: false
SELECT count() AS pair_count
FROM (
    SELECT user_id, event_type FROM events WHERE ts < toDateTime('2024-01-08 00:00:00')
    INTERSECT DISTINCT
    SELECT user_id, event_type FROM events WHERE ts >= toDateTime('2024-01-08 00:00:00') AND value >= 980
) AS common_pairs
