-- ordered: false
SELECT
    count(*) AS cnt,
    sum(value) AS total_value,
    avg(value) AS avg_value
FROM (
    SELECT
        value,
        avg(value) OVER (PARTITION BY user_id) AS user_avg
    FROM events
    WHERE value >= 200
) AS t
WHERE value > user_avg
