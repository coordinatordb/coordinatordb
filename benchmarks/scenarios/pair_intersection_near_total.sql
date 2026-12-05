-- ordered: false
SELECT count() AS pair_count
FROM (
    SELECT user_id, event_type FROM events WHERE user_id BETWEEN 1 AND 4000
    INTERSECT DISTINCT
    SELECT user_id, event_type FROM events WHERE user_id BETWEEN 2 AND 4001
) AS selected_pairs
