-- ordered: true
SELECT name, id, region
FROM users
WHERE id IN (
    SELECT user_id FROM events
    WHERE ts >= toDateTime('2024-01-10 00:00:00') AND ts < toDateTime('2024-01-11 00:00:00')
)
ORDER BY name, id
LIMIT 50
