-- ordered: true
SELECT avg(local_avg) AS mean_local_avg, sum(local_max - local_min) AS total_local_spread
FROM (
    SELECT
        min(value) OVER w AS local_min,
        max(value) OVER w AS local_max,
        avg(value) OVER w AS local_avg
    FROM events
    WINDOW w AS (
        PARTITION BY user_id
        ORDER BY ts, id
        ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING
    )
) AS rolling_stats
