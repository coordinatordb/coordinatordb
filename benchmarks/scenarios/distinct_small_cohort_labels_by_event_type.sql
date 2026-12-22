-- ordered: true
SELECT event_type,
       uniqExact(concat('c_', toString(user_id % 32))) AS distinct_cohorts,
       count() AS cnt
FROM events
WHERE value >= 250
GROUP BY event_type
ORDER BY event_type ASC
