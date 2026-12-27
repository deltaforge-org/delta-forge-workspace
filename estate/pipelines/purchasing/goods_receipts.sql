-- What comes in:  landing/warehouse/receipts/receipts_<yyyyMMdd>.json, a
--                 document a day with the receipts of the quay, each with lines
-- What it makes:  nordhavet.silver.goods_receipts, a row per receipt and line
--
-- The warehouse sends yesterday's receipts again in today's file, in case the
-- last one was lost. A receipt never changes once it is written, so MODE =
-- 'insert' adds the ones not seen before and leaves the others alone.
--
-- Oslo went to summer time on 29 March. The times come with their offset
-- (+01:00 before, +02:00 after) and are kept as the moment they name, in UTC.

PIPELINE goods_receipts
  DESCRIPTION 'What came in at the quay, by receipt and line'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW goods_receipts
  TYPE json
  SOURCE nh_files PATH 'landing/warehouse/receipts'
  INTO nordhavet.silver.goods_receipts
  COLUMNS (
    receipt_no   STRING,
    order_no     STRING,
    line_no      INT,
    received_at  TIMESTAMP,
    quantity     DECIMAL(18,3),
    passed       BOOLEAN
  )
  KEYS (receipt_no, line_no)
  WITH (
    FILE_PATTERN = 'receipts_*.json',
    MODE         = 'insert',
    -- The receipts are a list in the document, and the lines a list in each:
    -- a row per line, with the fields of its receipt beside it.
    JSON_FLATTEN_CONFIG = '{
      "root_path": "$.receipts",
      "explode_paths": ["$.lines"],
      "include_paths": ["$.receiptNo", "$.receivedAt", "$.orderNo",
                        "$.lines.no", "$.lines.material", "$.lines.quantity", "$.lines.inspection.passed"],
      "column_mappings": {
        "$.lines.no": "line_no",
        "$.lines.material": "material_no",
        "$.lines.quantity": "quantity",
        "$.lines.inspection.passed": "passed"
      }
    }'
  );
