-- What comes in:  nordhavet.gold.fact_production
-- What it makes:  sent/authorities/production_*.csv, a file per week of March
--
-- FROM and TO are the first and the last day that are reported, both included, and
-- they keep the names of the files the same from run to run.
-- A person changes them when the next month is opened. For another period once,
-- run the pipeline with a window instead: DATE_COLUMN is what it goes by.

PIPELINE production_to_authorities
  DESCRIPTION 'Production by well and day, as reported to the authorities'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'deliver'
  LIFECYCLE DEVELOPMENT;

FLOW production_report
  TYPE export
  SOURCE nordhavet.gold.fact_production
  INTO nh_files PATH 'sent/authorities'
  COLUMNS (
    date_key       EXCLUDE,
    version        EXCLUDE,
    df_inserted_at EXCLUDE,
    df_updated_at  EXCLUDE
  )
  WITH (
    FORMAT        = 'csv',
    FILE_NAME     = 'production',
    DATE_COLUMN   = 'production_day',
    FROM          = '2026-03-01',
    TO            = '2026-03-31',
    SPLIT_BY      = 'day',
    SPLIT_SIZE    = 7,
    ADD_TIMESTAMP = false,
    OVERWRITE     = true
  );
