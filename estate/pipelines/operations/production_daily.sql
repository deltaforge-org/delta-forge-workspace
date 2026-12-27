-- What comes in:  nordhavet.bronze.production_volumes, every version of a month
-- What it makes:  nordhavet.gold.fact_production, a row per well and day with
--                 the newest numbers
--
-- Two versions that arrive together both have a row for the same well and day.
-- DATASET_COLUMN says which is the newer, and that one stays. A version that
-- comes in a later run is passed over when it is older than the one the row is
-- from.
--
-- version is in CHANGE_IGNORE: the row says which version last changed the
-- numbers, not which one last repeated them.
--
-- What to look for, day by day:
--   30 March  gas of 12, 13 and 14 March had been given to the wrong well. Six
--             rows are updated, six are new, and the others are not touched

PIPELINE production_daily
  DESCRIPTION 'Production by well and day, the newest version'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'fact', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW fact_production
  TYPE table
  SOURCE nordhavet.bronze.production_volumes
  INTO nordhavet.gold.fact_production
  COLUMNS (
    date_key          INT AS CAST(date_format(production_day, 'yyyyMMdd') AS INT) VIRTUAL,
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (well_no, production_day)
  WITH (
    DATASET_COLUMN = 'version',
    CHANGE_IGNORE  = 'version'
  );
