-- What comes in:  nordhavet.silver.v_alarm_events and v_work_order_events, two
--                 views that say the same kind of thing about two systems
-- What it makes:  nordhavet.gold.event_log, what happened to each piece of
--                 equipment, in one table written by two flows
--
-- The first flow follows a number that only grows, the alarm's. Each run reads
-- the alarms above the greatest one the target has. The target holds rows of the
-- other flow too, whose numbers mean something else, so INCREMENTAL_SCOPE says
-- which rows the mark is taken from.
--
-- LOOKBACK reads the last 100 alarms again: one that was still on yesterday may
-- have been cleared since.
--
-- People ask this table about one piece of equipment, and about a period.
-- CLUSTER BY keeps the rows of a tag together, in order of time, so that such a
-- question reads few of the files. The flow that makes the table says it. The
-- second flow writes to the table as it is.

PIPELINE event_log
  DESCRIPTION 'Alarms and work orders of each piece of equipment, in order of time'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'gold'
  LIFECYCLE DEVELOPMENT;

CREATE OR REPLACE VIEW nordhavet.silver.v_alarm_events AS
SELECT
  'alarm'                          AS kind,
  CAST(alarm_no AS BIGINT)         AS event_no,
  tag,
  raised_at                        AS happened_at,
  message                          AS what,
  CAST(cleared_at IS NULL AS BOOLEAN) AS still_on
FROM nordhavet.bronze.alarms;

CREATE OR REPLACE VIEW nordhavet.silver.v_work_order_events AS
SELECT
  'work order'                     AS kind,
  CAST(replace(substr(work_order_no, 4), '-', '') AS BIGINT) AS event_no,
  tag,
  CAST(created_on AS TIMESTAMP)    AS happened_at,
  title                            AS what,
  status IN ('OPEN', 'STARTED')    AS still_on
FROM nordhavet.silver.work_orders
WHERE df_deleted_at IS NULL;

FLOW alarm_events
  TYPE table
  SOURCE nordhavet.silver.v_alarm_events
  INTO nordhavet.gold.event_log
  KEYS (kind, event_no)
  CLUSTER BY (tag, happened_at)
  WITH (
    INCREMENTAL_COLUMNS = 'event_no',
    INCREMENTAL_SCOPE   = 'kind = ''alarm''',
    LOOKBACK            = 100,
    FIRST_LOAD_BY       = 'key',           -- the first load in parts of 5000 alarms
    FIRST_LOAD_KEY      = 'event_no',
    FIRST_LOAD_SIZE     = 5000,
    FIRST_LOAD_KEY_MAX  = 90000
  );

-- Few rows, and any of them can change or go: without a column to read on by,
-- the whole view is read every time. A work order that is gone is taken out,
-- and DELETE_TARGET_FILTER sees to it that the alarms, which this flow does not
-- know, are not taken for gone.
FLOW work_order_events
  TYPE table
  SOURCE nordhavet.silver.v_work_order_events
  INTO nordhavet.gold.event_log
  KEYS (kind, event_no)
  WITH (
    SOURCE_FILTER        = 'happened_at >= TIMESTAMP ''2026-01-01''',
    DELETES              = 'delete',
    DELETE_TARGET_FILTER = 'kind = ''work order''',
    DELETE_KEYS          = 'kind, event_no',   -- what a gone row is found by; KEYS without it
    DELETE_LIMIT         = 50
  );
