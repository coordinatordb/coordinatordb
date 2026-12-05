-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE (user_id, event_type) IN (
    SELECT user_id, event_type
    FROM events
    WHERE id <= 25000 AND value >= 975
)
