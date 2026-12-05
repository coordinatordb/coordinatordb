-- ordered: false
SELECT avg(local_high - local_low) AS average_spread
FROM (
    SELECT min(value) OVER neighbors AS local_low, max(value) OVER neighbors AS local_high
    FROM events
    WINDOW neighbors AS (
        PARTITION BY user_id ORDER BY ts, id
        ROWS BETWEEN 2 PRECEDING AND 2 FOLLOWING
    )
) AS spreads
