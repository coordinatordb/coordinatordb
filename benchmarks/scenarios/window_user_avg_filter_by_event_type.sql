-- ordered: true
SELECT
    event_type,
    count(*) AS cnt,
    sum(value) AS total_value
FROM (
    SELECT
        event_type,
        value,
        avg(value) OVER (PARTITION BY user_id) AS user_avg
    FROM events
) AS t
WHERE value > user_avg
GROUP BY event_type
ORDER BY event_type ASC
