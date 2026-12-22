-- ordered: true
SELECT user_id,
       avgWeighted(value, toFloat64(id % 11 + 1)) AS w_avg,
       stddevPop(value) AS sd_val,
       count() AS cnt
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 100
