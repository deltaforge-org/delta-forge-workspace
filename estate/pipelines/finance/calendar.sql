-- What comes in:  nothing; the engine makes the days
-- What it makes:  nordhavet.gold.dim_date, a row per day with Norway's public
--                 holidays and working days
--
-- Easter 2026 falls right after the days of this estate: 2 and 3 April are
-- holidays, and so is 6 April. An invoice that falls due on Good Friday is paid
-- on the Tuesday after, and is_working_day is what tells.
--
-- There is no TO, so the calendar goes on by itself: a run in a new year adds
-- the next one. Any other run finds the days there and changes nothing.

PIPELINE calendar
  DESCRIPTION 'The date dimension, with the holidays of Norway'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'finance', 'dimension', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW dim_date
  TYPE calendar
  INTO nordhavet.gold.dim_date
  COLUMNS (
    pay_week AS iso_year || '-W' || lpad(CAST(iso_week_number AS STRING), 2, '0'),
    season   EXCLUDE
  )
  WITH (
    FROM        = '2025-01-01',
    YEARS_AHEAD = 1,
    COUNTRY     = 'NO',
    LANGUAGE    = 'en-GB',
    TIME_ZONE   = 'Europe/Oslo',
    OBSERVANCES = 'full'          -- names Christmas Eve and the like too
  );
