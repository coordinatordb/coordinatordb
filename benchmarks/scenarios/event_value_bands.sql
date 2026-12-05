-- ordered: true
SELECT CASE WHEN value < 100 THEN 'low'
            WHEN value < 900 THEN 'medium'
            ELSE 'high' END AS value_band,
       count() AS event_count
FROM events
GROUP BY value_band
ORDER BY value_band
