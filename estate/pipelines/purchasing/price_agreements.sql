-- What comes in:  landing/erp/agreements/agreements_<yyyyMMdd>.xlsx, a workbook
--                 Purchasing keeps by hand, a new one each quarter
-- What it makes:  nordhavet.silver.price_agreements, the prices that hold now
--
-- Every workbook is the whole of the agreements, so MODE = 'latest' keeps the
-- rows of the newest one alone. The newest is told by the date in its name, not
-- by when it was saved: opening last quarter's workbook changes nothing here.
--
-- What to look for, day by day:
--   27 March  15 prices for the first quarter
--   1 April   the workbook of the second quarter: 13 prices take the place of
--             the 15, in one commit

PIPELINE price_agreements
  DESCRIPTION 'The frame agreements of the current quarter'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW price_agreements
  TYPE excel
  SOURCE nh_files PATH 'landing/erp/agreements'
  INTO nordhavet.silver.price_agreements
  COLUMNS (
    agreed_price DECIMAL(18,2),
    valid_from   DATE,
    valid_to     DATE,
    contact      EXCLUDE
  )
  WITH (
    SHEET_NAME        = 'Prices',
    RANGE             = 'A3:G500',                 -- two title rows above the header
    MODE              = 'latest',
    FILE_DATE         = 'name',
    FILE_DATE_PATTERN = 'agreements_(?<year>\d{4})(?<month>\d{2})(?<day>\d{2})'
  );
