-- What comes in:  the simulator's forecasts and what the wells made
-- What it makes:  nordhavet.gold.forecast_check, a row per forecast and well: how
--                 far the forecast is from the oil that came
--
-- What to look for, day by day:
--   27 March  ISBRE_HM07 is right for NH-21, and has NH-22 nine percent too high
--   31 March  ISBRE_HM08 has NH-22 right as well. The old forecast is measured on
--             with every day that is added, so one sees how much better the new
--             one is

PIPELINE forecast_check
  DESCRIPTION 'The simulator held to the production'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'reservoir', 'operations', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $close_percent TYPE NUMBER DEFAULT 3
    DESCRIPTION 'A forecast this close to the production is good, in percent';

FLOW forecast_check
  TYPE sql
  SOURCE FILE 'calc/forecast_check.sql'
  INTO nordhavet.gold.forecast_check
  KEYS (run, well);
