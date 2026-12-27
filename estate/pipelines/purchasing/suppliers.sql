-- What comes in:  landing/erp/suppliers/suppliers.csv, the whole register,
--                 every day under the same name
-- What it makes:  nordhavet.gold.dim_supplier, every version of every supplier,
--                 with a number (supplier_sk) facts are joined by
--
-- HISTORY = 'scd2' keeps what a supplier was before: last year's purchases
-- still say the terms of last year. TRACKED names the columns whose change is
-- worth a new version. A new telephone number is not; it is written into the
-- current one.
--
-- What to look for, day by day:
--   27 March  12 suppliers, a version each
--   30 March  Fjordstål gives us 45 days to pay from that day on, and not 30: a
--             new version. One gets a new telephone number: none
--   31 March  one is new, one has another risk class, and one is gone: its
--             version is ended, and its row stays
--   1 April   the export was cut short after 4 suppliers. The other 8 would
--             look gone, which is more than DELETE_LIMIT allows, so none is
--             ended and the run says why

PIPELINE suppliers
  DESCRIPTION 'The supplier dimension, with history'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'dimension', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW suppliers
  TYPE csv
  SOURCE nh_files PATH 'landing/erp/suppliers'
  INTO nordhavet.gold.dim_supplier
  COLUMNS (
    supplier_no  STRING,
    payment_days INT,
    terms_since  DATE,
    exported_at  TIMESTAMP
  )
  KEYS (supplier_no)
  SURROGATE KEY supplier_sk FROM nordhavet.keys.supplier ON (supplier_no)
  WITH (
    HISTORY       = 'scd2',
    TRACKED       = 'name, country, currency, payment_days, risk_class',
    CHANGE_IGNORE = 'exported_at',   -- differs every day and says nothing
    DELETES       = 'delete',        -- with history: end the version, keep the row
    DELETE_LIMIT  = 20               -- percent of the suppliers; more is a cut export
  );
