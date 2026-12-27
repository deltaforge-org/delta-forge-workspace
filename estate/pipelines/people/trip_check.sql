-- What comes in:  the trip plan, the crew, courses, health certificates and
--                 laboratory results
-- What it makes:  nordhavet.gold.trip_check, a row per trip and person: whether
--                 the person can go, and if not, why
--
-- Every paper has to hold until the day of return, not only until departure.
-- The rules are in calc/trip_check.sql, in the order a planner would ask.
--
-- What to look for, day by day:
--   27 March  one certificate has run out, one runs out during the trip, one
--             course does, and one result must be seen by the doctor
--   30 March  the first has a new certificate and is cleared; another must see
--             the doctor
--   31 March  the laboratory took its result back, and that person is cleared.
--             One is unfit
--   1 April   the course is taken, and that person is cleared

PIPELINE trip_check
  DESCRIPTION 'Who can go offshore, and what is missing for the others'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'people', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW trip_check
  TYPE sql
  SOURCE FILE 'calc/trip_check.sql'
  INTO nordhavet.gold.trip_check
  KEYS (trip_no, person_no)
  WITH (DELETES = 'delete');
