-- ordered: true
SELECT user_id, max(value) / nullIf(sum(value), 0.0) AS peak_share
FROM events
GROUP BY user_id
ORDER BY user_id
