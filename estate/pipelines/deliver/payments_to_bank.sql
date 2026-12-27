-- What comes in:  nordhavet.gold.invoice_match, the invoice lines and whether
--                 they can be paid
-- What it makes:  sent/bank/<yyyy>/<MM>/payments_<first day>-<last day>.csv, what
--                 falls due in each month, for the accounting program that pays
--
-- That program is old. It wants semicolons, a byte order mark, and days as
-- 04/22/2026 00:00:00, which is VALUE_FORMAT = 'legacy'. COLUMNS chooses what it
-- gets and what the columns are called.
--
-- An export writes all it is asked for in every run. With ADD_TIMESTAMP = false
-- and OVERWRITE = true a month's file is written over, so there is one of each.
--
-- FROM and TO matter for that. A file is called by its first and last day, and
-- without them those are the first and last day there is. When a later invoice
-- came in, the month would get a second file beside the first, and the bank would
-- pay twice.
--
-- An export never deletes a file. If nothing were left to pay in a month, its
-- file of an earlier run would stay, so empty the folder when the bank has it.

PIPELINE payments_to_bank
  DESCRIPTION 'What to pay, by the month it falls due'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'finance', 'deliver'
  LIFECYCLE DEVELOPMENT;

FLOW payments
  TYPE export
  SOURCE nordhavet.gold.invoice_match
  INTO nh_files PATH 'sent/bank'
  COLUMNS (
    order_no          EXCLUDE,
    material_no       EXCLUDE,
    ordered_quantity  EXCLUDE,
    verdict           EXCLUDE,
    quantity          EXCLUDE,
    received_quantity EXCLUDE,
    unit_price        EXCLUDE,
    order_price       EXCLUDE,
    df_inserted_at    EXCLUDE,
    df_updated_at     EXCLUDE
  )
  WITH (
    FORMAT        = 'csv',
    SOURCE_FILTER = 'verdict = ''pay''',
    DATE_COLUMN   = 'due_date',
    FROM          = '2026-01-01',
    TO            = '2026-12-31',
    SPLIT_BY      = 'month',
    SPLIT_SIZE    = 1,
    SUBFOLDER     = 'YYYY/MM',
    FILE_NAME     = 'payments',
    DELIMITER     = ';',
    QUOTE         = '"',
    ENCODING      = 'utf8bom',
    VALUE_FORMAT  = 'legacy',
    ADD_TIMESTAMP = false,
    OVERWRITE     = true
  );
