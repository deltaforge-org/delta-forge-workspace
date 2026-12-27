-- What comes in:  nordhavet.silver.v_vibration_hourly, a view that sums up
--                 nordhavet.bronze.vibration by the hour
-- What it makes:  nordhavet.silver.vibration_hourly, a row per pump and hour
--
-- A Delta table is read on by its version. A view has none, and neither has a
-- table in another database, so the flow goes by a date: it reads on from the
-- latest hour the target has, less OVERLAP days for readings that come late. A
-- row read twice is applied once, since the flow has KEYS.
--
-- The first load of a large source can be cut in parts, each committed on its
-- own: a load that is stopped goes on where it was. Here a part is two days, and
-- two parts are read at a time. Later runs read on as usual.

PIPELINE vibration_hourly
  DESCRIPTION 'Vibration by pump and hour'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'silver'
  LIFECYCLE DEVELOPMENT;

CREATE OR REPLACE VIEW nordhavet.silver.v_vibration_hourly AS
SELECT
  pump,
  date_trunc('hour', measured_at)          AS hour_start,
  CAST(AVG(rms_mm_s) AS DECIMAL(9,3))      AS rms_mean,
  CAST(MAX(rms_mm_s) AS DECIMAL(9,3))      AS rms_max,
  CAST(MAX(bearing_c) AS DECIMAL(9,2))     AS bearing_max_c,
  COUNT(*)                                 AS readings
FROM nordhavet.bronze.vibration
GROUP BY pump, date_trunc('hour', measured_at);

FLOW vibration_hourly
  TYPE table
  SOURCE nordhavet.silver.v_vibration_hourly
  INTO nordhavet.silver.vibration_hourly
  KEYS (pump, hour_start)
  WITH (
    DATE_COLUMN        = 'hour_start',
    OVERLAP            = '2 days',
    FIRST_LOAD_BY      = 'day',
    FIRST_LOAD_SIZE    = 2,
    FIRST_LOAD_FROM    = '2026-03-23',
    FIRST_LOAD_TO      = '2026-03-31',
    FIRST_LOAD_THREADS = 2
  );
