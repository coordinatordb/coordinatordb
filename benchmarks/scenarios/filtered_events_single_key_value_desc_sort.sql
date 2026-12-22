-- ordered: true
SELECT id, value
FROM events
WHERE value >= 930
ORDER BY value DESC, id DESC
