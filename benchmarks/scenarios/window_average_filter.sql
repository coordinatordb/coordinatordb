-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM (
    SELECT value, avg(value) OVER (PARTITION BY user_id) AS user_average
    FROM events
) AS scored_events
WHERE value > user_average
