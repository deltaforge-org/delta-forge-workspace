-- Holds the tables of operations to what they must have, row by row.
--
-- Written by tools/expected.py, which works the rows out from the source files
-- without DeltaForge and puts them in expected/*.csv. Do not edit it: change
-- the script and run it again.
--
-- Run it after the pipelines have loaded a day, and say which day it was. The
-- first table that differs stops the run, with how many rows do.

PIPELINE check_operations
  DESCRIPTION 'Compares the tables of operations with rows worked out without DeltaForge'
  TAGS 'check', 'operations'
  LIFECYCLE DEVELOPMENT
  PARAMETER $day TYPE DATE DEFAULT '2026-04-01'
    DESCRIPTION 'The last day that was delivered and loaded';

-- nordhavet.bronze.sensor_readings
FLOW expected_sensor_readings
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.sensor_readings
  COLUMNS (
    day DATE,
    gateway STRING,
    tag STRING,
    read_at TIMESTAMP,
    read_on DATE,
    value DOUBLE,
    unit STRING,
    quality STRING
  )
  WITH (FILE_PATTERN = 'sensor_readings.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT gateway, tag, read_at, read_on, value, unit, quality
  FROM nordhavet.expected.sensor_readings
  WHERE day = $day
),
has AS (
  SELECT gateway, tag, read_at, read_on, value, unit, quality
  FROM nordhavet.bronze.sensor_readings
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
  SELECT alarm_no, tag, raised_at, cleared_at, priority, reading, alarm_limit, loop_no, message, concat_key
  FROM nordhavet.expected.alarms
  WHERE day = $day
),
has AS (
  SELECT alarm_no, tag, raised_at, cleared_at, priority, reading, alarm_limit, loop_no, message, df_concat_key AS concat_key
  FROM nordhavet.bronze.alarms
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.dim_equipment
FLOW expected_dim_equipment
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.dim_equipment
  COLUMNS (
    day DATE,
    tag STRING,
    description STRING,
    area STRING,
    maker STRING,
    installed DATE,
    drawing STRING
  )
  WITH (FILE_PATTERN = 'dim_equipment.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT tag, description, area, maker, installed, drawing
  FROM nordhavet.expected.dim_equipment
  WHERE day = $day
),
has AS (
  SELECT tag, description, area, maker, installed, drawing
  FROM nordhavet.gold.dim_equipment
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.work_orders
FLOW expected_work_orders
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.work_orders
  COLUMNS (
    day DATE,
    work_order_no STRING,
    tag STRING,
    title STRING,
    status STRING,
    created_on DATE,
    due_on DATE,
    hours DECIMAL(8,2),
    is_gone BOOLEAN
  )
  WITH (FILE_PATTERN = 'work_orders.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT work_order_no, tag, title, status, created_on, due_on, hours, is_gone
  FROM nordhavet.expected.work_orders
  WHERE day = $day
),
has AS (
  SELECT work_order_no, tag, title, status, created_on, due_on, hours, df_deleted_at IS NOT NULL AS is_gone
  FROM nordhavet.silver.work_orders
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.hired_items
FLOW expected_hired_items
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.hired_items
  COLUMNS (
    day DATE,
    item_no STRING,
    description STRING,
    supplier_no STRING,
    location STRING,
    day_rate DECIMAL(10,2),
    changed_at TIMESTAMP,
    is_gone BOOLEAN
  )
  WITH (FILE_PATTERN = 'hired_items.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT item_no, description, supplier_no, location, day_rate, changed_at, is_gone
  FROM nordhavet.expected.hired_items
  WHERE day = $day
),
has AS (
  SELECT item_no, description, supplier_no, location, day_rate, changed_at, df_deleted_at IS NOT NULL AS is_gone
  FROM nordhavet.silver.hired_items
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.hired_items_history
FLOW expected_hired_items_history
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.hired_items_history
  COLUMNS (
    day DATE,
    item_no STRING,
    description STRING,
    supplier_no STRING,
    location STRING,
    day_rate DECIMAL(10,2),
    began_at TIMESTAMP,
    ended_at TIMESTAMP,
    is_current INT
  )
  WITH (FILE_PATTERN = 'hired_items_history.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT item_no, description, supplier_no, location, day_rate, began_at, ended_at, is_current
  FROM nordhavet.expected.hired_items_history
  WHERE day = $day
),
has AS (
  SELECT item_no, description, supplier_no, location, day_rate, df_valid_from AS began_at, CASE WHEN year(df_valid_to) < 9999 THEN df_valid_to END AS ended_at, df_is_current AS is_current
  FROM nordhavet.gold.hired_items_history
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.hired_items_known
FLOW expected_hired_items_known
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.hired_items_known
  COLUMNS (
    day DATE,
    item_no STRING,
    description STRING,
    supplier_no STRING,
    location STRING,
    day_rate DECIMAL(10,2),
    began_at TIMESTAMP,
    ended_at TIMESTAMP,
    is_current INT,
    known_since TIMESTAMP,
    known_until TIMESTAMP
  )
  WITH (FILE_PATTERN = 'hired_items_known.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT item_no, description, supplier_no, location, day_rate, began_at, ended_at, is_current, known_since, known_until
  FROM nordhavet.expected.hired_items_known
  WHERE day = $day
),
has AS (
  SELECT item_no, description, supplier_no, location, day_rate, df_valid_from AS began_at, CASE WHEN year(df_valid_to) < 9999 THEN df_valid_to END AS ended_at, df_is_current AS is_current, known_from AS known_since, CASE WHEN year(known_to) < 9999 THEN known_to END AS known_until
  FROM nordhavet.gold.hired_items_known
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.work_permits
FLOW expected_work_permits
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.work_permits
  COLUMNS (
    day DATE,
    permit_no STRING,
    area STRING,
    job STRING,
    people INT,
    valid_from TIMESTAMP,
    valid_to TIMESTAMP,
    status STRING,
    changed_at TIMESTAMP,
    is_gone BOOLEAN
  )
  WITH (FILE_PATTERN = 'work_permits.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT permit_no, area, job, people, valid_from, valid_to, status, changed_at, is_gone
  FROM nordhavet.expected.work_permits
  WHERE day = $day
),
has AS (
  SELECT permit_no, area, job, people, valid_from, valid_to, status, changed_at, df_deleted_at IS NOT NULL AS is_gone
  FROM nordhavet.silver.work_permits
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.work_permits_dropped
FLOW expected_work_permits_dropped
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.work_permits_dropped
  COLUMNS (
    day DATE,
    permit_no STRING,
    area STRING,
    job STRING,
    people INT,
    valid_from TIMESTAMP,
    valid_to TIMESTAMP,
    status STRING,
    changed_at TIMESTAMP,
    dropped_by STRING
  )
  WITH (FILE_PATTERN = 'work_permits_dropped.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT permit_no, area, job, people, valid_from, valid_to, status, changed_at, dropped_by
  FROM nordhavet.expected.work_permits_dropped
  WHERE day = $day
),
has AS (
  SELECT permit_no, area, job, people, valid_from, valid_to, status, changed_at, df_dropped_by AS dropped_by
  FROM nordhavet.silver.work_permits_dropped
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.spare_parts
FLOW expected_spare_parts
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.spare_parts
  COLUMNS (
    day DATE,
    part_no STRING,
    description STRING,
    shelf STRING,
    quantity DECIMAL(18,3),
    counted_on DATE,
    is_gone BOOLEAN
  )
  WITH (FILE_PATTERN = 'spare_parts.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT part_no, description, shelf, quantity, counted_on, is_gone
  FROM nordhavet.expected.spare_parts
  WHERE day = $day
),
has AS (
  SELECT part_no, description, shelf, quantity, counted_on, df_deleted_at IS NOT NULL AS is_gone
  FROM nordhavet.silver.spare_parts
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.bronze.production_volumes
FLOW expected_production_volumes
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.production_volumes
  COLUMNS (
    day DATE,
    well_no STRING,
    production_day DATE,
    oil_sm3 DECIMAL(12,2),
    gas_sm3 DECIMAL(14,2),
    water_sm3 DECIMAL(12,2),
    hours_on DECIMAL(4,1),
    version INT
  )
  WITH (FILE_PATTERN = 'production_volumes.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT well_no, production_day, oil_sm3, gas_sm3, water_sm3, hours_on, version
  FROM nordhavet.expected.production_volumes
  WHERE day = $day
),
has AS (
  SELECT well_no, production_day, oil_sm3, gas_sm3, water_sm3, hours_on, version
  FROM nordhavet.bronze.production_volumes
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.fact_production
FLOW expected_fact_production
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.fact_production
  COLUMNS (
    day DATE,
    date_key INT,
    well_no STRING,
    production_day DATE,
    oil_sm3 DECIMAL(12,2),
    gas_sm3 DECIMAL(14,2),
    water_sm3 DECIMAL(12,2),
    hours_on DECIMAL(4,1),
    version INT
  )
  WITH (FILE_PATTERN = 'fact_production.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT date_key, well_no, production_day, oil_sm3, gas_sm3, water_sm3, hours_on, version
  FROM nordhavet.expected.fact_production
  WHERE day = $day
),
has AS (
  SELECT date_key, well_no, production_day, oil_sm3, gas_sm3, water_sm3, hours_on, version
  FROM nordhavet.gold.fact_production
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.silver.vibration_hourly
FLOW expected_vibration_hourly
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.vibration_hourly
  COLUMNS (
    day DATE,
    pump STRING,
    hour_start TIMESTAMP,
    rms_mean DECIMAL(9,3),
    rms_max DECIMAL(9,3),
    bearing_max_c DECIMAL(9,2),
    readings INT
  )
  WITH (FILE_PATTERN = 'vibration_hourly.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT pump, hour_start, rms_mean, rms_max, bearing_max_c, readings
  FROM nordhavet.expected.vibration_hourly
  WHERE day = $day
),
has AS (
  SELECT pump, hour_start, rms_mean, rms_max, bearing_max_c, readings
  FROM nordhavet.silver.vibration_hourly
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.bronze.tank_levels
FLOW expected_tank_levels
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.tank_levels
  COLUMNS (
    day DATE,
    tank STRING,
    measured_at TIMESTAMP,
    level_m DECIMAL(6,3),
    temperature_c DECIMAL(4,1)
  )
  WITH (FILE_PATTERN = 'tank_levels.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT tank, measured_at, level_m, temperature_c
  FROM nordhavet.expected.tank_levels
  WHERE day = $day
),
has AS (
  SELECT tank, measured_at, level_m, temperature_c
  FROM nordhavet.bronze.tank_levels
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.event_log
FLOW expected_event_log
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.event_log
  COLUMNS (
    day DATE,
    kind STRING,
    event_no INT,
    tag STRING,
    happened_at TIMESTAMP,
    what STRING,
    still_on BOOLEAN
  )
  WITH (FILE_PATTERN = 'event_log.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT kind, event_no, tag, happened_at, what, still_on
  FROM nordhavet.expected.event_log
  WHERE day = $day
),
has AS (
  SELECT kind, event_no, tag, happened_at, what, still_on
  FROM nordhavet.gold.event_log
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;

-- nordhavet.gold.pump_health
FLOW expected_pump_health
  TYPE csv
  SOURCE nh_files PATH 'expected'
  INTO nordhavet.expected.pump_health
  COLUMNS (
    day DATE,
    health_day DATE,
    pump STRING,
    rms_mean DECIMAL(9,3),
    rms_usual DECIMAL(9,2),
    bearing_max_c DECIMAL(9,2),
    alarms INT,
    work_order_no STRING,
    verdict STRING
  )
  WITH (FILE_PATTERN = 'pump_health.csv');

ASSERT ERROR ROW_COUNT = 0
WITH must_have AS (
  SELECT health_day, pump, rms_mean, rms_usual, bearing_max_c, alarms, work_order_no, verdict
  FROM nordhavet.expected.pump_health
  WHERE day = $day
),
has AS (
  SELECT health_day, pump, rms_mean, rms_usual, bearing_max_c, alarms, work_order_no, verdict
  FROM nordhavet.gold.pump_health
)
SELECT 'missing' AS problem, m.* FROM (SELECT * FROM must_have EXCEPT ALL SELECT * FROM has) m
UNION ALL
SELECT 'too many' AS problem, h.* FROM (SELECT * FROM has EXCEPT ALL SELECT * FROM must_have) h;
