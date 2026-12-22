-- ordered: true
SELECT count() AS qualified_users
FROM (
    SELECT user_id
    FROM events
    WHERE event_type = 'event_05'
      AND value >= 700
    GROUP BY user_id
    HAVING count() >= 5
) AS matching_users
