-- ordered: false
SELECT uniqExact(concat('u', toString(user_id))) AS distinct_user_tags
FROM events
WHERE value >= 750
