-- ordered: true
SELECT count() AS row_count, sum(value) AS total_value
FROM (
    SELECT value, max(value) OVER (PARTITION BY user_id) AS user_max
    FROM events
) AS scored_events
WHERE value >= user_max * 0.9
