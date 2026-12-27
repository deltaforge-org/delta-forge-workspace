-- What comes in:  nordhavet.gold.fact_purchases
-- What it makes:  sent/auditor/purchases_*.zip, three Parquet files that together
--                 hold every purchase, each in a zip archive of its own
--
-- The auditor asks for this a few times a year, so it has no schedule and is in
-- no batch. A person runs it.
--
-- SPLIT_BY = 'key' cuts a table by ranges of a number, here in three parts of
-- about as many suppliers. The parts are written at the same time and are of one
-- version of the table, however long it takes.
--
-- ADD_TIMESTAMP puts the time of the run in every name. The ranges move when a
-- supplier is new, and the time is what tells which three files belong together.

PIPELINE purchases_to_auditor
  DESCRIPTION 'All purchases as Parquet, for the auditor'
  TAGS 'finance', 'deliver'
  LIFECYCLE DEVELOPMENT;

FLOW purchases
  TYPE export
  SOURCE nordhavet.gold.fact_purchases
  INTO nh_files PATH 'sent/auditor'
  COLUMNS (df_inserted_at EXCLUDE, df_updated_at EXCLUDE)   -- when we loaded a row is ours to know
  WITH (
    FORMAT        = 'parquet',
    FILE_NAME     = 'purchases',
    SPLIT_BY      = 'key',
    SPLIT_KEY     = 'supplier_sk',
    SPLIT_PARTS   = 3,
    THREADS       = 3,
    COMPRESSION   = 'zstd',
    ZIP           = true,
    ADD_TIMESTAMP = true
  );
