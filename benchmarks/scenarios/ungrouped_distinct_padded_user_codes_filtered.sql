-- ordered: false
SELECT uniqExact(leftPad(toString(user_id), 6, '0')) AS distinct_codes
FROM events
WHERE event_type IN ('event_03', 'event_07', 'event_11')
