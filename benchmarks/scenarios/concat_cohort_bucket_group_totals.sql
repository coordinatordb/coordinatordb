-- ordered: true
SELECT concat('cohort_', toString(user_id % 32)) AS cohort,
       count() AS cnt,
       sum(value) AS total_value
FROM events
GROUP BY cohort
ORDER BY cohort ASC
