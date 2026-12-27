-- Holds the tables that got a new column on 31 March to what they must have,
-- that column among them. Run it from that day on: before it, the column is not
-- there.
--
-- Written by tools/expected.py. Do not edit it: change the script and run it
-- again.

PIPELINE check_new_columns
  DESCRIPTION 'Compares the tables that got a new column with rows worked out without DeltaForge'
  TAGS 'check'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded, 31 March or later';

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
  SELECT file_name, order_no, line_no, supplier_no, material_no, order_date, delivery_date, quantity, unit, unit_price, currency, amount, project, note, cost_center
  FROM nordhavet.expected.order_lines
  WHERE day = $day
),
has AS (
  SELECT df_file_name AS file_name, order_no, line_no, supplier_no, material_no, order_date, delivery_date, quantity, unit, unit_price, currency, amount, project, note, cost_center
  FROM nordhavet.bronze.order_lines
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

-- nordhavet.bronze.alarms
FLOW expected_alarms
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.alarms
  COLUMNS (
    day DATE,
    alarm_no INT,
    tag STRING,
    raised_at TIMESTAMP,
    cleared_at TIMESTAMP,
    priority INT,
    reading DECIMAL(10,2),
    alarm_limit DECIMAL(10,2),
    loop_no STRING,
    message STRING,
    shift STRING,
    concat_key STRING
  )
  WITH (FILE_PATTERN = 'alarms.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT alarm_no, tag, raised_at, cleared_at, priority, reading, alarm_limit, loop_no, message, shift, concat_key
  FROM nordhavet.expected.alarms
  WHERE day = $day
),
has AS (
  SELECT alarm_no, tag, raised_at, cleared_at, priority, reading, alarm_limit, loop_no, message, shift, df_concat_key AS concat_key
  FROM nordhavet.bronze.alarms
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
