-- ordered: true
SELECT day, position_in_day, id, value
FROM (
    SELECT toDate(ts) AS day, id, value,
           row_number() OVER (PARTITION BY toDate(ts) ORDER BY value DESC, id ASC) AS position_in_day
    FROM events
    WHERE value >= 500
) AS ranked_events
WHERE position_in_day <= 5
ORDER BY day, position_in_day
