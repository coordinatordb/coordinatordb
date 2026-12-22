-- ordered: false
SELECT
    count(*) AS row_count,
    sum(value) AS total_value,
    avg(value) AS avg_value
FROM (
    SELECT
        value,
        max(value) OVER (PARTITION BY user_id) AS user_max
    FROM events
) AS t
WHERE value >= user_max
