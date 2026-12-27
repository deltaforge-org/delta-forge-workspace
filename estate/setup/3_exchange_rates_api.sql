-- The exchange rates of Norges Bank, the central bank of Norway: an open API
-- that asks for no sign-in. Run it after 1_zones.sql.
-- https://app.norges-bank.no/query/index.html#/en/

CREATE CONNECTION IF NOT EXISTS norges_bank
  TYPE = rest_api
  OPTIONS (
    base_url     = 'https://data.norges-bank.no',
    auth_mode    = 'none',
    storage_zone = 'nh_files',
    base_path    = 'landing/norges_bank',
    timeout_secs = '60'
  );

-- One request for all four currencies: every business day of the period. The
-- days of this estate are in the spring of 2026, so the period ends there. In a
-- pipeline of your own, leave endPeriod out and get the rates up to today.
CREATE API ENDPOINT IF NOT EXISTS nh_files.norges_bank.exchange_rates
  URL '/api/data/EXR/{series}'
  RESPONSE FORMAT XML
  OPTIONS (
    'path_param.series'       = 'B.USD+EUR+GBP+DKK.NOK.SP',
    'query_param.startPeriod' = '2026-01-02',
    'query_param.endPeriod'   = '2026-04-01',
    'query_param.format'      = 'sdmx-compact-2.1',
    write.skip_empty          = 'true'
  );
