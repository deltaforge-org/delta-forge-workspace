-- What comes in:  landing/operations/alarms/alarms_<yyyyMMdd>.ndjson, a JSON
--                 object on each line, from the alarm logger
-- What it makes:  nordhavet.bronze.alarms, a row per alarm, and beside it
--                 alarms_landing (the rows as they were read) and alarms_proof
--                 (what each file's rows were counted and summed to)
--
-- Only three columns are declared. The others take the type their values read
-- as, chosen from every row (SAMPLE = 0) when at least 95 of 100 agree. "014"
-- stays text, since as a number it would lose its zero.
--
-- An alarm is worth having with a value missing, so this flow is lenient where
-- the ones for money hold the file.
--
-- What to look for, day by day:
--   30 March  a reading says OVR, above what the instrument can show. The row
--             comes in with no value there; alarms_landing has what was sent
--   31 March  a line was cut when the logger restarted. It is left out, and
--             flow_files() says so. The alarms also have a new field, shift

PIPELINE alarms
  DESCRIPTION 'Alarms from the control room on Isbre A'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW alarms
  TYPE ndjson
  SOURCE nh_files PATH 'landing/operations/alarms'
  INTO nordhavet.bronze.alarms
  COLUMNS (
    reading    DECIMAL(10,2),
    raised_at  TIMESTAMP,
    cleared_at TIMESTAMP
  )
  WITH (
    FILE_PATTERN         = 'alarms_*.ndjson',
    INFER_TYPES          = true,
    SAMPLE               = 0,
    THRESHOLD            = 0.95,
    LEADING_ZEROS        = true,
    ON_CONVERT_ERROR     = 'null',   -- a value that does not read becomes null
    ON_ERROR_RESUME      = true,     -- a line that does not read is left out
    CONCAT_KEY           = 'tag, alarm_no',
    CONCAT_KEY_SEPARATOR = '/',
    LANDING_COPY         = true,
    PROOF_TABLES         = true,
    JSON_FLATTEN_CONFIG  = '{
      "column_mappings": {
        "$.alarmNo": "alarm_no",
        "$.raisedAt": "raised_at",
        "$.clearedAt": "cleared_at",
        "$.reading.value": "reading",
        "$.reading.limit": "alarm_limit",
        "$.loop": "loop_no",
        "$.text": "message"
      }
    }'
  );

SELECT relative_path, state, loaded_rows, reason
FROM flow_files('nordhavet.bronze.alarms')
ORDER BY relative_path;
