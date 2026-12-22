-- ordered: false
SELECT count() AS row_count, sum(wide_min) AS min_sum, sum(wide_max) AS max_sum
FROM (
    SELECT
        min(value) OVER (PARTITION BY user_id ORDER BY id ROWS BETWEEN 6 PRECEDING AND 6 FOLLOWING) AS wide_min,
        max(value) OVER (PARTITION BY user_id ORDER BY id ROWS BETWEEN 6 PRECEDING AND 6 FOLLOWING) AS wide_max
    FROM events
) AS wide_windows
