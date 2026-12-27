-- What comes in:  nordhavet.bronze.logs, the logs that passed the rules
-- What it makes:  sent/osdu/logs/..., the curves of each log as the Parquet
--                 chunks the Wellbore DDMS of OSDU takes, sent/osdu/logs.csv, the
--                 manifest with a row per log, and nordhavet.gold.osdu_manifest,
--                 the same as a table
--
-- The flow writes files; your own OSDU client sends them. payload_hash is the
-- same as long as the values are, so it tells which logs are new or changed
-- since the last delivery.

PIPELINE logs_to_osdu
  DESCRIPTION 'Approved logs as OSDU bulk data, with a manifest'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'deliver'
  LIFECYCLE DEVELOPMENT;

FLOW logs_osdu
  TYPE export
  SOURCE nordhavet.bronze.logs
  INTO nh_files PATH 'sent/osdu'
  KEYS (wellbore, run)
  WITH (
    FORMAT            = 'osdu',
    FILE_NAME         = 'logs',
    REFERENCE_CURVE   = 'DEPT',
    EMPTY_CURVES      = 'drop',         -- NPHI is in some logs only
    MAX_CHUNK_VALUES  = 1000000,        -- the DDMS takes ten times as many
    MAX_CHUNK_COLUMNS = 500,
    ADD_TIMESTAMP     = false,
    OVERWRITE         = true
  );

FLOW osdu_manifest
  TYPE csv
  SOURCE nh_files PATH 'sent/osdu'
  INTO nordhavet.gold.osdu_manifest
  COLUMNS (exported_at EXCLUDE)
  KEYS (wellbore, run)
  WITH (FILE_PATTERN = '/logs.csv');
