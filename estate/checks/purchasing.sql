-- Holds the tables of purchasing to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_purchasing
  DESCRIPTION 'Compares the tables of purchasing with rows worked out without DeltaForge'
  TAGS 'check', 'purchasing'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.bronze.order_lines
FLOW expected_order_lines
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.order_lines
  COLUMNS (
    day DATE,
    file_name STRING,
    order_no STRING,
    line_no INT,
    supplier_no STRING,
    material_no STRING,
    order_date DATE,
    delivery_date DATE,
    quantity DECIMAL(18,3),
    unit STRING,
    unit_price DECIMAL(18,2),
    currency STRING,
    amount DECIMAL(18,2),
    project STRING,
    note STRING,
    cost_center STRING
  )
  WITH (FILE_PATTERN = 'order_lines.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT file_name, order_no, line_no, supplier_no, material_no, order_date, delivery_date, quantity, unit, unit_price, currency, amount, project, note
  FROM nordhavet.expected.order_lines
  WHERE day = $day
),
has AS (
  SELECT df_file_name AS file_name, order_no, line_no, supplier_no, material_no, order_date, delivery_date, quantity, unit, unit_price, currency, amount, project, note
  FROM nordhavet.bronze.order_lines
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.dim_supplier
FLOW expected_dim_supplier
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.dim_supplier
  COLUMNS (
    day DATE,
    supplier_no STRING,
    name STRING,
    org_no STRING,
    country STRING,
    currency STRING,
    payment_days INT,
    terms_since DATE,
    risk_class STRING,
    phone STRING,
    is_current INT
  )
  WITH (FILE_PATTERN = 'dim_supplier.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT supplier_no, name, org_no, country, currency, payment_days, terms_since, risk_class, phone, is_current
  FROM nordhavet.expected.dim_supplier
  WHERE day = $day
),
has AS (
  SELECT supplier_no, name, org_no, country, currency, payment_days, terms_since, risk_class, phone, df_is_current AS is_current
  FROM nordhavet.gold.dim_supplier
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.materials
FLOW expected_materials
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.materials
  COLUMNS (
    day DATE,
    material_no STRING,
    description STRING,
    `group` STRING,
    unit STRING,
    un_number STRING,
    is_hazard BOOLEAN,
    is_deleted BOOLEAN
  )
  WITH (FILE_PATTERN = 'materials.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT material_no, description, `group`, unit, un_number, is_hazard, is_deleted
  FROM nordhavet.expected.materials
  WHERE day = $day
),
has AS (
  SELECT material_no, description, `group` AS `group`, unit, un_number, is_hazard, df_deleted_at IS NOT NULL AS is_deleted
  FROM nordhavet.silver.materials
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.price_agreements
FLOW expected_price_agreements
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.price_agreements
  COLUMNS (
    day DATE,
    supplier_no STRING,
    material_no STRING,
    agreed_price DECIMAL(18,2),
    currency STRING,
    valid_from DATE,
    valid_to DATE
  )
  WITH (FILE_PATTERN = 'price_agreements.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT supplier_no, material_no, agreed_price, currency, valid_from, valid_to
  FROM nordhavet.expected.price_agreements
  WHERE day = $day
),
has AS (
  SELECT supplier_no, material_no, agreed_price, currency, valid_from, valid_to
  FROM nordhavet.silver.price_agreements
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.goods_receipts
FLOW expected_goods_receipts
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.goods_receipts
  COLUMNS (
    day DATE,
    receipt_no STRING,
    line_no INT,
    order_no STRING,
    received_at TIMESTAMP,
    material_no STRING,
    quantity DECIMAL(18,3),
    passed BOOLEAN
  )
  WITH (FILE_PATTERN = 'goods_receipts.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT receipt_no, line_no, order_no, received_at, material_no, quantity, passed
  FROM nordhavet.expected.goods_receipts
  WHERE day = $day
),
has AS (
  SELECT receipt_no, line_no, order_no, received_at, material_no, quantity, passed
  FROM nordhavet.silver.goods_receipts
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.invoices
FLOW expected_invoices
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.invoices
  COLUMNS (
    day DATE,
    supplier_no STRING,
    invoice_no STRING,
    order_no STRING,
    invoice_date DATE,
    currency STRING
  )
  WITH (FILE_PATTERN = 'invoices.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT supplier_no, invoice_no, order_no, invoice_date, currency
  FROM nordhavet.expected.invoices
  WHERE day = $day
),
has AS (
  SELECT supplier_no, invoice_no, order_no, invoice_date, currency
  FROM nordhavet.silver.invoices
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.invoice_lines
FLOW expected_invoice_lines
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.invoice_lines
  COLUMNS (
    day DATE,
    supplier_no STRING,
    invoice_no STRING,
    line_no INT,
    material_no STRING,
    quantity DECIMAL(18,3),
    unit STRING,
    amount DECIMAL(18,2),
    unit_price DECIMAL(18,2)
  )
  WITH (FILE_PATTERN = 'invoice_lines.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT supplier_no, invoice_no, line_no, material_no, quantity, unit, amount, unit_price
  FROM nordhavet.expected.invoice_lines
  WHERE day = $day
),
has AS (
  SELECT supplier_no, invoice_no, line_no, material_no, quantity, unit, amount, unit_price
  FROM nordhavet.silver.invoice_lines
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.fact_purchases
FLOW expected_fact_purchases
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.fact_purchases
  COLUMNS (
    day DATE,
    order_no STRING,
    line_no INT,
    supplier_no STRING,
    material_no STRING,
    quantity DECIMAL(18,3),
    unit_price DECIMAL(18,2),
    amount DECIMAL(18,2),
    date_key INT,
    delivery_date_key INT
  )
  WITH (FILE_PATTERN = 'fact_purchases.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT order_no, line_no, supplier_no, material_no, quantity, unit_price, amount, date_key, delivery_date_key
  FROM nordhavet.expected.fact_purchases
  WHERE day = $day
),
has AS (
  SELECT order_no, line_no, supplier_no, material_no, quantity, unit_price, amount, date_key, delivery_date_key
  FROM nordhavet.gold.fact_purchases
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.invoice_match
FLOW expected_invoice_match
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.invoice_match
  COLUMNS (
    day DATE,
    supplier_no STRING,
    invoice_no STRING,
    line_no INT,
    order_no STRING,
    invoice_date DATE,
    due_date DATE,
    quantity DECIMAL(18,3),
    received_quantity DECIMAL(18,3),
    unit_price DECIMAL(18,2),
    order_price DECIMAL(18,2),
    currency STRING,
    amount DECIMAL(18,2),
    amount_nok DECIMAL(18,2),
    verdict STRING
  )
  WITH (FILE_PATTERN = 'invoice_match.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT supplier_no, invoice_no, line_no, order_no, invoice_date, due_date, quantity, received_quantity, unit_price, order_price, currency, amount, amount_nok, verdict
  FROM nordhavet.expected.invoice_match
  WHERE day = $day
),
has AS (
  SELECT supplier_no, invoice_no, line_no, order_no, invoice_date, due_date, quantity, received_quantity, unit_price, order_price, currency, amount, amount_nok, verdict
  FROM nordhavet.gold.invoice_match
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.verdict_log
FLOW expected_verdict_log
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.verdict_log
  COLUMNS (
    day DATE,
    supplier_no STRING,
    invoice_no STRING,
    line_no INT,
    order_no STRING,
    invoice_date DATE,
    due_date DATE,
    quantity DECIMAL(18,3),
    received_quantity DECIMAL(18,3),
    unit_price DECIMAL(18,2),
    order_price DECIMAL(18,2),
    currency STRING,
    amount DECIMAL(18,2),
    amount_nok DECIMAL(18,2),
    verdict STRING
  )
  WITH (FILE_PATTERN = 'verdict_log.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT supplier_no, invoice_no, line_no, order_no, invoice_date, due_date, quantity, received_quantity, unit_price, order_price, currency, amount, amount_nok, verdict
  FROM nordhavet.expected.verdict_log
  WHERE day = $day
),
has AS (
  SELECT supplier_no, invoice_no, line_no, order_no, invoice_date, due_date, quantity, received_quantity, unit_price, order_price, currency, amount, amount_nok, verdict
  FROM nordhavet.gold.verdict_log
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.open_commitments
FLOW expected_open_commitments
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.open_commitments
  COLUMNS (
    day DATE,
    project STRING,
    open_lines INT,
    open_nok DECIMAL(18,2)
  )
  WITH (FILE_PATTERN = 'open_commitments.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT project, open_lines, open_nok
  FROM nordhavet.expected.open_commitments
  WHERE day = $day
),
has AS (
  SELECT project, open_lines, open_nok
  FROM nordhavet.gold.open_commitments
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
