-- The rates are to be worked out in another way. Build them from the answers we have.
--
-- A flow of an API asks it at every run and keeps each answer as it came. With
-- FETCH = false it asks nothing and loads what is kept, and RELOAD = 'all' takes
-- every answer, not only the new ones. The bank is left alone, and the numbers
-- are the ones it gave at the time. By the key, nothing is there twice.
--
-- Change the flow in pipelines/finance/exchange_rates.sql first, and give this
-- one the same COLUMNS. FETCH and RELOAD are for this one run: in the pipeline
-- they would keep it from ever getting a new rate.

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
    }',
    FETCH  = false,
    RELOAD = 'all'
  );
