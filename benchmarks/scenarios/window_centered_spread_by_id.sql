-- ordered: false
SELECT avg(local_avg) AS mean_local_avg, sum(local_max - local_min) AS total_local_spread
FROM (
    SELECT
        min(value) OVER (PARTITION BY user_id ORDER BY id ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS local_min,
        max(value) OVER (PARTITION BY user_id ORDER BY id ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS local_max,
        avg(value) OVER (PARTITION BY user_id ORDER BY id ROWS BETWEEN 3 PRECEDING AND 3 FOLLOWING) AS local_avg
    FROM events
) AS rolling_stats
