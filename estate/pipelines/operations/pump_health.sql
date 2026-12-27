-- What comes in:  vibration by the hour, alarms and work orders
-- What it makes:  nordhavet.gold.pump_health, a row per pump and day: how it is
--                 and what should be done
--
-- A snapshot table. Each run works out the newest whole day alone, and
-- RELOAD_COLUMN puts its rows in the place of the rows of that same day. The
-- days before stay as they were judged then, and a run repeated on the same day
-- does not add its rows twice. RELOAD_COLUMN goes by a text column, so the
-- script gives the day as text too: snapshot.
--
-- The rules are in calc/pump_health.sql. $rms_limit can be given for a run.
--
-- What to look for, day by day:
--   30 March  pump B shakes more than the week before: 'watch'
--   31 March  it is above the limit and nobody is on it: 'needs a work order'
--   1 April   maintenance has opened one: 'work order open'

PIPELINE pump_health
  DESCRIPTION 'How each export pump is, day by day'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'operations', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $rms_limit TYPE NUMBER DEFAULT 7.1
    DESCRIPTION 'The vibration, in mm/s, above which a pump must be seen to';

FLOW pump_health
  TYPE sql
  SOURCE FILE 'calc/pump_health.sql'
  INTO nordhavet.gold.pump_health
  WITH (RELOAD_COLUMN = 'snapshot');
