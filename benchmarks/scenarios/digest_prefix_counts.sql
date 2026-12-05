-- ordered: true
SELECT substring(hex(SHA256(toString(id))), 1, 2) AS digest_prefix, count() AS event_count
FROM events
GROUP BY digest_prefix
ORDER BY digest_prefix
