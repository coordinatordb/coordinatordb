-- ordered: false
SELECT count() AS distinct_values
FROM (
    SELECT value
    FROM events
    GROUP BY value
) AS unique_values
