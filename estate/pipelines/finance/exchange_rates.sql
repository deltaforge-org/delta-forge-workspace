-- What comes in:  the exchange rates of Norges Bank, from its open API
-- What it makes:  nordhavet.silver.exchange_rates, a row per currency and day
--
-- The flow asks the bank, keeps the answer as it came, under nh_files, and loads
-- the pages that are new since its last run. If the bank does not answer, the run
-- fails and the table stays as it was. If the table is ever to be worked out in
-- another way, the answers are still there:
-- runbook/load_the_rates_again.sql takes them without asking the bank.
--
-- Look at unit_mult. The bank gives the Danish krone per 100 (unit_mult 2) and
-- the others per 1 (unit_mult 0). nok_per_unit has that worked out, so nobody
-- who uses the table has to know.
--
-- Every run asks for the whole period again. The days the table has are left
-- alone, and a day the bank corrected is updated.

PIPELINE exchange_rates
  DESCRIPTION 'Daily exchange rates from Norges Bank'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'finance', 'silver', 'api'
  LIFECYCLE DEVELOPMENT;

FLOW exchange_rates
  TYPE api
  SOURCE nh_files.norges_bank.exchange_rates
  INTO nordhavet.silver.exchange_rates
  COLUMNS (
    currency     STRING,
    rate_date    DATE,
    unit_mult    INT,
    rate         DECIMAL(18,6),
    nok_per_unit DECIMAL(18,8) AS rate / CASE unit_mult WHEN 2 THEN 100 ELSE 1 END VIRTUAL
  )
  KEYS (currency, rate_date)
  WITH (
    -- <Series BASE_CUR="DKK" UNIT_MULT="2"><Obs TIME_PERIOD="..." OBS_VALUE="..."/>...
    XML_FLATTEN_CONFIG = '{
      "row_xpath": "//Series",
      "row_relative_paths": true,
      "attribute_prefix": "",
      "explode_paths": ["/Obs"],
      "include_paths": ["/@BASE_CUR", "/@UNIT_MULT", "/Obs/@TIME_PERIOD", "/Obs/@OBS_VALUE"],
      "column_mappings": {
        "/@BASE_CUR": "currency",
        "/@UNIT_MULT": "unit_mult",
        "/Obs/@TIME_PERIOD": "rate_date",
        "/Obs/@OBS_VALUE": "rate"
      }
    }'
  );
