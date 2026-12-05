-- ordered: false
SELECT id, region
FROM users
WHERE hex(name) = '757365725F3432'
