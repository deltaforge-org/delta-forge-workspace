-- Holds the tables of finance to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_finance
  DESCRIPTION 'Compares the tables of finance with rows worked out without DeltaForge'
  TAGS 'check', 'finance'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.silver.exchange_rates
FLOW expected_exchange_rates
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.exchange_rates
  COLUMNS (
    day DATE,
    currency STRING,
    rate_date DATE,
    rate DECIMAL(18,6),
    nok_per_unit DECIMAL(18,8)
  )
  WITH (FILE_PATTERN = 'exchange_rates.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT currency, rate_date, rate, nok_per_unit
  FROM nordhavet.expected.exchange_rates
  WHERE day = $day
),
has AS (
  SELECT currency, rate_date, rate, nok_per_unit
  FROM nordhavet.silver.exchange_rates
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.dim_date
FLOW expected_dim_date
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.dim_date
  COLUMNS (
    day DATE,
    date_key INT,
    date DATE,
    month_name STRING,
    iso_year INT,
    iso_week_number INT,
    pay_week STRING,
    is_weekend BOOLEAN,
    is_holiday BOOLEAN,
    is_working_day BOOLEAN,
    working_day_of_month INT
  )
  WITH (FILE_PATTERN = 'dim_date.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT date_key, date, month_name, iso_year, iso_week_number, pay_week, is_weekend, is_holiday, is_working_day, working_day_of_month
  FROM nordhavet.expected.dim_date
  WHERE day = $day
),
has AS (
  SELECT date_key, date, month_name, iso_year, iso_week_number, pay_week, is_weekend, is_holiday, is_working_day, working_day_of_month
  FROM nordhavet.gold.dim_date
  WHERE year = 2026
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.dim_date_owner
FLOW expected_dim_date_owner
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.dim_date_owner
  COLUMNS (
    day DATE,
    date_key INT,
    fiscal_year INT,
    fiscal_quarter INT,
    fiscal_month INT,
    fiscal_label STRING
  )
  WITH (FILE_PATTERN = 'dim_date_owner.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT date_key, fiscal_year, fiscal_quarter, fiscal_month, fiscal_label
  FROM nordhavet.expected.dim_date_owner
  WHERE day = $day
),
has AS (
  SELECT date_key, fiscal_year, fiscal_quarter, fiscal_month, fiscal_label
  FROM nordhavet.gold.dim_date_owner
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
