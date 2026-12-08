CREATE OR REPLACE TABLE customers AS
SELECT
  id AS customer_id,
  CONCAT('Customer ', CAST(id AS STRING)) AS full_name,
  ['Retail','Premium','Business'][OFFSET(MOD(ABS(FARM_FINGERPRINT(CONCAT('seg', CAST(id AS STRING)))), 3))] AS segment,
  ['Hyderabad','Dubai','Riyadh','Mumbai','Abu Dhabi'][OFFSET(MOD(ABS(FARM_FINGERPRINT(CONCAT('city', CAST(id AS STRING)))), 5))] AS city,
  DATE_ADD(DATE '2020-01-01', INTERVAL MOD(ABS(FARM_FINGERPRINT(CONCAT('join', CAST(id AS STRING)))), 1500) DAY) AS joined_date
FROM UNNEST(GENERATE_ARRAY(1, 1000)) AS id;

CREATE OR REPLACE TABLE accounts AS
SELECT
  n AS account_id,
  MOD(n, 1000) + 1 AS customer_id,
  ['Savings','Current','Credit'][OFFSET(MOD(ABS(FARM_FINGERPRINT(CONCAT('type', CAST(n AS STRING)))), 3))] AS account_type,
  ['active','active','active','closed'][OFFSET(MOD(ABS(FARM_FINGERPRINT(CONCAT('st', CAST(n AS STRING)))), 4))] AS status,
  DATE_ADD(DATE '2020-06-01', INTERVAL MOD(ABS(FARM_FINGERPRINT(CONCAT('open', CAST(n AS STRING)))), 1200) DAY) AS opened_date
FROM UNNEST(GENERATE_ARRAY(1, 1500)) AS n;

CREATE OR REPLACE TABLE transactions AS
SELECT
  n AS transaction_id,
  1 + MOD(ABS(FARM_FINGERPRINT(CONCAT('acc', CAST(n AS STRING)))), 1500) AS account_id,
  DATE_ADD(DATE '2024-01-01', INTERVAL MOD(ABS(FARM_FINGERPRINT(CONCAT('dt', CAST(n AS STRING)))), 700) DAY) AS transaction_date,
  ['deposit','withdrawal','transfer','payment'][OFFSET(MOD(ABS(FARM_FINGERPRINT(CONCAT('tt', CAST(n AS STRING)))), 4))] AS transaction_type,
  ROUND((10 + MOD(ABS(FARM_FINGERPRINT(CONCAT('amt', CAST(n AS STRING)))), 200000) / 100)
    * IF(MOD(ABS(FARM_FINGERPRINT(CONCAT('big', CAST(n AS STRING)))), 50) = 0, 25, 1), 2) AS amount
FROM UNNEST(GENERATE_ARRAY(1, 50000)) AS n;
