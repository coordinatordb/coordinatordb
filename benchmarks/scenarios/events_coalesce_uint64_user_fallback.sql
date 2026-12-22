-- ordered: true
SELECT event_type,
       count() AS event_count,
       max(coalesce(CASE WHEN user_id < 1000 THEN NULL ELSE user_id END, 1000)) AS max_clamped_user
FROM events
WHERE value >= 500
GROUP BY event_type
ORDER BY event_type
