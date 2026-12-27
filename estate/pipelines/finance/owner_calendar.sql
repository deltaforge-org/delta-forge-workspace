-- What comes in:  nothing; the engine makes the days
-- What it makes:  nordhavet.gold.dim_date_owner, the calendar of the owner in
--                 London, whose year runs from April to March
--
-- The same days as in calendar.sql have other periods here: 31 March 2026 is
-- the last day of fiscal year 2026, and 1 April the first of 2027, since the
-- owner names a year by the calendar year it ends in.

PIPELINE owner_calendar
  DESCRIPTION 'The date dimension of the owner, fiscal year from April'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'finance', 'dimension', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW dim_date_owner
  TYPE calendar
  INTO nordhavet.gold.dim_date_owner
  COLUMNS (
    fiscal_label AS 'FY' || fiscal_year || ' Q' || fiscal_quarter
  )
  WITH (
    FROM                    = '2025-04-01',
    TO                      = '2027-03-31',   -- two fiscal years, and no more
    LANGUAGE                = 'en-GB',
    TIME_ZONE               = 'Europe/London',
    OBSERVANCES             = 'none',
    FISCAL_YEAR_START_MONTH = 4,
    FISCAL_YEAR_NAMED_BY    = 'end',
    NAMES                   = 'deltaforge',
    SYSTEM_COLUMNS          = 'inserted, updated, status'
  );
