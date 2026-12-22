-- ordered: true
SELECT
    user_id % 16 AS bucket,
    min(value) AS min_val,
    max(value) AS max_val
FROM (
    SELECT DISTINCT user_id, value
    FROM events
    WHERE value >= 200
) AS d
GROUP BY bucket
ORDER BY bucket ASC
