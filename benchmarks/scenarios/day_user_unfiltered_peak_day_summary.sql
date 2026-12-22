-- ordered: true
SELECT day,
       count() AS active_users,
       sum(total_val) AS day_total,
       max(cnt) AS peak_user_cnt
FROM (
    SELECT toDate(ts) AS day,
           user_id,
           count() AS cnt,
           sum(value) AS total_val
    FROM events
    GROUP BY day, user_id
) AS ud
GROUP BY day
ORDER BY day
