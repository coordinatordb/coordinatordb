-- ordered: true
SELECT concat('cohort_', toString(user_id % 16)) AS cohort,
       toDate(ts) AS day,
       count() AS cnt,
       sum(value) AS total_value
FROM events
WHERE value >= 400
GROUP BY cohort, day
ORDER BY cnt DESC, cohort ASC, day ASC
LIMIT 50
