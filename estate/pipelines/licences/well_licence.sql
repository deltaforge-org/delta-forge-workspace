-- What comes in:  the paths of the wells and the map of the licences
-- What it makes:  nordhavet.gold.well_licence, through whose licences each well
--                 goes, and from which depth to which
--
-- What to look for, day by day:
--   27 March  every well is in PL 1201, which is ours
--   1 April   NH-24 is finished, and its last stations are on the other side of
--             the border, in PL 1187 of Skarv Petroleum. On the licence map alone
--             nobody would see that, nor in the survey alone

PIPELINE well_licence
  DESCRIPTION 'In whose licences the wells are'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'licences', 'drilling', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW well_licence
  TYPE sql
  SOURCE FILE 'calc/well_licence.sql'
  INTO nordhavet.gold.well_licence
  KEYS (well, licence)
  WITH (DELETES = 'delete');

-- Where we are in somebody else's.
SELECT l.*
FROM nordhavet.gold.well_licence l
WHERE l.holder <> 'Nordhavet Energy'
ORDER BY well, from_md_m;
