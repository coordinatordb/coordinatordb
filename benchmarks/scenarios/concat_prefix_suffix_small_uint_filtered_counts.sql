-- ordered: true
SELECT concat('seg-', toString(user_id % 24), '-v1') AS segment,
       count() AS cnt,
       avg(value) AS avg_val
FROM events
WHERE value >= 300
GROUP BY segment
ORDER BY segment ASC
