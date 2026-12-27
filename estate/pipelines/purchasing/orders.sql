-- What comes in:  landing/erp/orders/orders_<yyyyMMdd>.csv, the lines ordered
--                 that day, written by an old ERP: semicolons, one-byte
--                 letters, 27.03.2026 for a date and 1.234,50 for a number
-- What it makes:  nordhavet.bronze.order_lines, a row per line
--
-- There are no KEYS: the file is the unit. When the ERP sends a file again,
-- all its rows take the place of the earlier version's, in one commit, so a
-- line that was withdrawn goes too.
--
-- What to look for, day by day:
--   27 March  the first file, orders from January on
--   30 March  a quantity reads '1O', with the letter O. The file is held, none
--             of its rows are loaded, and flow_files() says which value it was
--   31 March  the same file comes corrected and is loaded. The file of the day
--             has a new column, cost_center, and the table gets it too
--   1 April   the file of 27 March comes again: a price is changed, a line gone

PIPELINE orders
  DESCRIPTION 'Order lines from the ERP, typed'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW order_lines
  TYPE csv
  SOURCE nh_files PATH 'landing/erp/orders'
  INTO nordhavet.bronze.order_lines
  COLUMNS (
    order_no      STRING,                             -- 0045101 keeps its zeros
    line_no       INT,
    order_date    DATE FORMAT 'dd.MM.yyyy',
    delivery_date DATE FORMAT 'dd.MM.yyyy',
    quantity      DECIMAL(18,3) FORMAT '#.##0,00',
    unit_price    DECIMAL(18,2) FORMAT '#.##0,00',
    amount        DECIMAL(18,2) AS quantity * unit_price VIRTUAL,
    note          AS nullif(trim(note), ''),
    buyer         EXCLUDE                             -- a person's name; no report needs it
  )
  WITH (
    FILE_PATTERN     = 'orders_*.csv',
    DELIMITER        = ';',
    HEADER           = true,
    QUOTE            = '"',
    ENCODING         = 'windows-1252',
    ON_CONVERT_ERROR = 'hold',      -- a value that does not read holds its file
    EVOLVE           = 'adapt',     -- the table follows a column that is new
    HASH_KEY         = 'order_no, line_no'
  );

-- What became of each file, and why.
SELECT relative_path, state, loaded_rows, reason
FROM flow_files('nordhavet.bronze.order_lines')
ORDER BY relative_path;
