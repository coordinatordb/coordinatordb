-- ordered: false
SELECT count() AS row_count, sum(value) AS total_value
FROM events
WHERE match(event_type, '^event_[012][13579]$')
