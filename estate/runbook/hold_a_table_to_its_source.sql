-- Somebody changed rows of a table by hand. Put them right.
--
-- A table flow reads only what changed in its source, so it does not see that.
-- FULL_LOAD = true reads the whole source and applies it by key: rows that differ
-- are updated, and no other row is touched. "Full load" among the run options
-- of a pipeline in the app does the same, for every flow in it.
--
-- The versions of a month are applied one after the other, so a day that was
-- corrected goes to its first value and on to its last. The run counts those
-- updates too.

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
    CHANGE_IGNORE  = 'version',
    FULL_LOAD      = true
  );
