-- ordered: true
SELECT concat('b-', leftPad(toString(user_id % 32), 3, '0')) AS bucket_code,
       count() AS cnt,
       avg(value) AS avg_val
FROM events
GROUP BY bucket_code
ORDER BY bucket_code ASC
