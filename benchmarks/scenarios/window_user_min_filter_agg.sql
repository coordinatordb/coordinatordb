-- ordered: false
SELECT
    count(*) AS row_count,
    sum(value) AS total_value
FROM (
    SELECT
        value,
        min(value) OVER (PARTITION BY user_id) AS user_min
    FROM events
) AS t
WHERE value <= user_min
