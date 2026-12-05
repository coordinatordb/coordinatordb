-- ordered: true
SELECT nullIf(user_id % 128, 0) AS user_bucket,
       count() AS row_count,
       count(CASE WHEN value >= 250 THEN value ELSE NULL END) AS qualifying_count,
       avg(CASE WHEN value >= 250 THEN value ELSE NULL END) AS qualifying_average
FROM events
GROUP BY user_bucket
ORDER BY user_bucket ASC NULLS LAST
