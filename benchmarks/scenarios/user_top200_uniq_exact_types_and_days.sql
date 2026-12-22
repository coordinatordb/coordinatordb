-- ordered: true
SELECT user_id,
       uniqExact(event_type) AS distinct_types,
       uniqExact(toDate(ts)) AS distinct_days,
       count() AS cnt
FROM events
GROUP BY user_id
ORDER BY user_id ASC
LIMIT 200
