-- ordered: true
SELECT user_id, count() AS event_count
FROM events
WHERE user_id IN (42, 314, 709, 1013, 1511, 2029, 2718, 3253,
                  4001, 5003, 6011, 7001, 8009, 9001, 9503, 9973)
GROUP BY user_id
ORDER BY user_id
