-- What comes in:  nordhavet.silver.v_alarm_events, a view of the alarms
-- What it makes:  sent/maker/pump_alarms_<time of the run>.parquet, the alarms of
--                 the export pumps since the last time, for the company that made
--                 them
--
-- The maker asks for this before a service, so it has no schedule and is in no
-- batch. A person runs it.
--
-- A view has no versions to compare. What is new in it is told by a column whose
-- value is greater in every new row: INCREMENTAL_COLUMNS = 'event_no', the number
-- of the alarm. A run writes the alarms past the greatest number that was sent.
-- A row that is gone cannot be seen this way, and an alarm is never taken out.
--
-- An alarm that was still on when it was sent can have been cleared since, and its
-- number is the same. LOOKBACK = 20 sends the last twenty numbers once more. The maker
-- writes them over the ones it has, by the number (KEYS). It also means that every
-- run makes a file.

PIPELINE alarms_to_maker
  DESCRIPTION 'The alarms of the export pumps since the last time, for their maker'
  TAGS 'operations', 'deliver'
  LIFECYCLE DEVELOPMENT;

FLOW pump_alarms
  TYPE export
  SOURCE nordhavet.silver.v_alarm_events
  INTO nh_files PATH 'sent/maker'
  COLUMNS (kind EXCLUDE)
  KEYS (event_no)
  WITH (
    FORMAT              = 'parquet',
    FILE_NAME           = 'pump_alarms',
    SOURCE_FILTER       = 'tag LIKE ''P-%''',
    INCREMENTAL_COLUMNS = 'event_no',
    LOOKBACK            = 20
  );
