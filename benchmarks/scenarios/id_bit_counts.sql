-- ordered: true
SELECT bitCount(id) AS set_bits, count() AS event_count
FROM events
GROUP BY set_bits
ORDER BY set_bits
