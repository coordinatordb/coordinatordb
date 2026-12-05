-- ordered: true
SELECT arrayCount(step -> step < 0, arrayDifference([v01, v06, v12, v19])) AS falling_steps,
       count() AS row_count
FROM wide_events
GROUP BY falling_steps
ORDER BY falling_steps
