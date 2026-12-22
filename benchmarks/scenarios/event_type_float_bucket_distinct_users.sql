-- ordered: true
SELECT
    event_type,
    floor(value / 250) AS quartile,
    uniqExact(user_id) AS distinct_users,
    count() AS cnt
FROM events
GROUP BY event_type, quartile
ORDER BY event_type ASC, quartile ASC
LIMIT 100
