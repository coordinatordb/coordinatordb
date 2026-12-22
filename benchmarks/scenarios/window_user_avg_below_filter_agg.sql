-- ordered: false
SELECT
    count(*) AS row_count,
    sum(value) AS total_value,
    min(value) AS min_val,
    max(value) AS max_val
FROM (
    SELECT
        value,
        avg(value) OVER (PARTITION BY user_id) AS user_avg
    FROM events
) AS t
WHERE value < user_avg
