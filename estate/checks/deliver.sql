-- Holds the tables of deliver to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_deliver
  DESCRIPTION 'Compares the tables of deliver with rows worked out without DeltaForge'
  TAGS 'check', 'deliver'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- The files that were sent, read back as their receivers would.
FLOW sent_payments
  TYPE csv
  SOURCE nh_files PATH 'sent/bank'
  INTO nordhavet.qc.sent_payments
  COLUMNS (
    line_no      INT,
    invoice_date TIMESTAMP FORMAT 'MM/dd/yyyy HH:mm:ss',
    due_date     TIMESTAMP FORMAT 'MM/dd/yyyy HH:mm:ss',
    amount       DECIMAL(18,2),
    amount_nok   DECIMAL(18,2)
  )
  WITH (
    MODE         = 'mirror',
    RECURSIVE    = true,
    FILE_PATTERN = 'payments_*.csv',
    DELIMITER    = ';'
  );

FLOW sent_production
  TYPE csv
  SOURCE nh_files PATH 'sent/authorities'
  INTO nordhavet.qc.sent_production
  COLUMNS (
    production_day DATE,
    oil_sm3        DECIMAL(12,2),
    gas_sm3        DECIMAL(14,2),
    water_sm3      DECIMAL(12,2),
    hours_on       DECIMAL(4,1)
  )
  WITH (MODE = 'mirror', FILE_PATTERN = 'production_*.csv');

-- Every file of changes there is, each read once.
FLOW sent_hired_items
  TYPE csv
  SOURCE nh_files PATH 'sent/base'
  INTO nordhavet.qc.sent_hired_items
  COLUMNS (
    day_rate   DECIMAL(10,2),
    changed_at TIMESTAMP
  )
  WITH (FILE_PATTERN = 'hired_items_*.csv');

FLOW sent_curves
  TYPE parquet
  SOURCE nh_files PATH 'sent/osdu/logs'
  INTO nordhavet.qc.sent_curves
  WITH (MODE = 'mirror', RECURSIVE = true, FILE_PATTERN = 'chunk_*.parquet');

-- nordhavet.qc.sent_payments
FLOW expected_sent_payments
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.sent_payments
  COLUMNS (
    day DATE,
    month STRING,
    supplier_no STRING,
    invoice_no STRING,
    line_no INT,
    invoice_date DATE,
    due_date DATE,
    currency STRING,
    amount DECIMAL(18,2),
    amount_nok DECIMAL(18,2)
  )
  WITH (FILE_PATTERN = 'sent_payments.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT month, supplier_no, invoice_no, line_no, invoice_date, due_date, currency, amount, amount_nok
  FROM nordhavet.expected.sent_payments
  WHERE day = $day
),
has AS (
  SELECT split_part(replace(df_file_path, '\', '/'), '/', -3) || '/' || split_part(replace(df_file_path, '\', '/'), '/', -2) AS month, supplier_no, invoice_no, line_no, CAST(invoice_date AS DATE) AS invoice_date, CAST(due_date AS DATE) AS due_date, currency, amount, amount_nok
  FROM nordhavet.qc.sent_payments
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.qc.sent_production
FLOW expected_sent_production
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.sent_production
  COLUMNS (
    day DATE,
    file_name STRING,
    well_no STRING,
    production_day DATE,
    oil_sm3 DECIMAL(12,2),
    gas_sm3 DECIMAL(14,2),
    water_sm3 DECIMAL(12,2),
    hours_on DECIMAL(4,1)
  )
  WITH (FILE_PATTERN = 'sent_production.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT file_name, well_no, production_day, oil_sm3, gas_sm3, water_sm3, hours_on
  FROM nordhavet.expected.sent_production
  WHERE day = $day
),
has AS (
  SELECT df_file_name AS file_name, well_no, production_day, oil_sm3, gas_sm3, water_sm3, hours_on
  FROM nordhavet.qc.sent_production
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.qc.sent_hired_items
FLOW expected_sent_hired_items
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.sent_hired_items
  COLUMNS (
    day DATE,
    item_no STRING,
    description STRING,
    supplier_no STRING,
    location STRING,
    day_rate DECIMAL(10,2),
    changed_at TIMESTAMP,
    change STRING
  )
  WITH (FILE_PATTERN = 'sent_hired_items.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT item_no, description, supplier_no, location, day_rate, changed_at, change
  FROM nordhavet.expected.sent_hired_items
  WHERE day = $day
),
has AS (
  SELECT item_no, description, supplier_no, location, day_rate, changed_at, change
  FROM nordhavet.qc.sent_hired_items
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.qc.sent_curves
FLOW expected_sent_curves
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.sent_curves
  COLUMNS (
    day DATE,
    wellbore STRING,
    run STRING,
    dept DOUBLE,
    gr DOUBLE,
    rhob DOUBLE,
    nphi DOUBLE
  )
  WITH (FILE_PATTERN = 'sent_curves.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT wellbore, run, dept, gr, rhob, nphi
  FROM nordhavet.expected.sent_curves
  WHERE day = $day
),
has AS (
  SELECT split_part(replace(df_file_path, '\', '/'), '/', -3) AS wellbore, split_part(replace(df_file_path, '\', '/'), '/', -2) AS run, dept, gr, rhob, nphi
  FROM nordhavet.qc.sent_curves
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
