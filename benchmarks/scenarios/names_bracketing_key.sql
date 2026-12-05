-- ordered: false
SELECT maxIf(name, name < 'user_500') AS previous_name,
       minIf(name, name > 'user_500') AS next_name
FROM users
