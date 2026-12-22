-- ordered: false
SELECT count() AS matched_rows,
       avg(e.value + w.v03) AS avg_comb,
       sum(w.v11) AS sum_v11
FROM events AS e
INNER JOIN users AS u ON e.user_id = u.id
INNER JOIN wide_events AS w ON e.id = w.id
WHERE e.event_type IN ('event_02', 'event_04')
  AND u.region IN ('region_01', 'region_02', 'region_03', 'region_04', 'region_05', 'region_06', 'region_07', 'region_08')
