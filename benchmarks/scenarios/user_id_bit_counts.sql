-- ordered: true
SELECT bitCount(user_id) AS set_bits, count() AS event_count, avg(value) AS avg_value
FROM events
GROUP BY set_bits
ORDER BY set_bits
