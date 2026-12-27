-- What comes in:  landing/edi/invoices/*.edi, invoices from the suppliers as
--                 EDIFACT INVOIC messages, several to a file
-- What it makes:  nordhavet.silver.invoices, a row per invoice, and
--                 nordhavet.bronze.invoice_segments, the lines as they stand
--                 in the messages, for invoice_lines.sql to put together
--
-- Two flows read the same files. The first keeps one row per message; a
-- supplier who sends an invoice twice still has one, since its number is the
-- key. The second gives a row for each LIN, QTY, PRI and MOA segment.
--
-- What to look for, day by day:
--   30 March  one supplier sends an invoice again, in a new file: no new row
--   31 March  a file's trailer counts other segments than the file has, as when
--             it was cut or edited. It is held whole, and nothing of it is loaded
--   1 April   the file comes whole, under the same name, and is loaded

PIPELINE supplier_invoices
  DESCRIPTION 'Invoices from the suppliers, EDIFACT INVOIC'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'silver', 'edi'
  LIFECYCLE DEVELOPMENT;

FLOW invoices
  TYPE edi
  SOURCE nh_files PATH 'landing/edi/invoices'
  INTO nordhavet.silver.invoices
  COLUMNS (
    invoice_no   STRING AS bgm_2 VIRTUAL,
    invoice_date DATE   AS to_date(dtm_1_2, 'yyyyMMdd') VIRTUAL,
    order_no     STRING AS rff_1_2 VIRTUAL,
    supplier_no  STRING AS nad_2_1 VIRTUAL,
    currency     STRING AS cux_1_2 VIRTUAL,
    df_transaction_json EXCLUDE
  )
  KEYS (supplier_no, invoice_no)
  WITH (
    FILE_PATTERN = '*.edi',
    ENCODING     = 'iso-8859-1',
    EDI_CONFIG   = '{
      "materialized_paths": ["bgm_2", "dtm_1_2", "rff_1_2", "nad_2_1", "cux_1_2"],
      "repeating_segment_mode": "first"
    }'
  );

FLOW invoice_segments
  TYPE edi
  SOURCE nh_files PATH 'landing/edi/invoices'
  INTO nordhavet.bronze.invoice_segments
  WITH (
    FILE_PATTERN = '*.edi',
    ENCODING     = 'iso-8859-1',
    EDI_CONFIG   = '{
      "materialized_paths": ["bgm_2", "lin_1", "lin_3_1", "qty_1_2", "qty_1_3", "pri_1_2", "moa_1_1", "moa_1_2"],
      "repeating_segments": ["LIN", "QTY", "PRI", "MOA"],
      "repeating_segment_mode": "explode"
    }'
  );
