-- What comes in:  nordhavet.bronze.order_lines, a Delta table
-- What it makes:  nordhavet.gold.fact_purchases, a row per order line with the
--                 numbers its dimensions are joined by
--
-- A table flow reads a Delta table on by its version: only the rows inserted
-- and deleted since the last run. When the ERP sends a file again, all its rows
-- are written anew in order_lines, yet here only the line whose price changed is
-- updated, and only the one that was withdrawn is taken out.
--
-- supplier_sk comes from the same lookup table the supplier dimension takes it
-- from, so the two agree whichever of them runs first.

PIPELINE fact_purchases
  DESCRIPTION 'Order lines as a fact table'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'fact', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW fact_purchases
  TYPE table
  SOURCE nordhavet.bronze.order_lines
  INTO nordhavet.gold.fact_purchases
  COLUMNS (
    date_key          INT AS CAST(date_format(order_date, 'yyyyMMdd') AS INT) VIRTUAL,
    delivery_date_key INT AS CAST(date_format(delivery_date, 'yyyyMMdd') AS INT) VIRTUAL,
    note              EXCLUDE,
    df_row_hash       EXCLUDE,
    df_file_path      EXCLUDE,
    df_file_name      EXCLUDE,
    df_file_size      EXCLUDE,
    df_file_modified  EXCLUDE,
    df_dataset        EXCLUDE,
    df_ingestion_time EXCLUDE,
    df_row_number     EXCLUDE
  )
  KEYS (order_no, line_no)
  SURROGATE KEY supplier_sk FROM nordhavet.keys.supplier ON (supplier_no)
  SURROGATE KEY material_sk FROM nordhavet.keys.material ON (material_no)
  WITH (
    MODE    = 'upsert',
    DELETES = 'delete'
  );
