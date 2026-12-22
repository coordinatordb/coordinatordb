-- ordered: true
SELECT band, count(*) AS cnt, min(value) AS min_val, max(value) AS max_val, sum(value) AS total_val
FROM (
    SELECT 'bottom' AS band, value FROM events WHERE value < 250
    UNION ALL
    SELECT 'top' AS band, value FROM events WHERE value >= 750
) AS bands
GROUP BY band
ORDER BY band
