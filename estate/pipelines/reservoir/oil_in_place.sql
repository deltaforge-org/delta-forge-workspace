-- What comes in:  the depth maps and the sand found in the wells
-- What it makes:  nordhavet.gold.oil_in_place, how much oil lies in the
--                 reservoir, a row per map it was worked out from
--
-- The table keeps a row for every map there has been. A reserve that changes has
-- to be explained, and the first question is what it was before. The row of the
-- newest map follows the logs; the others stand as they were when their map was
-- taken out of use.
--
-- What to look for, day by day:
--   27 March  258 million cubic metres of rock, and in it 17.5 million of oil,
--             as measured at the surface
--   30 March  two more logs, with a little less in them: 17.3
--   31 March  the new maps have less rock above the contact: a second row, 16.3
--   1 April   a log in its final version: 15.8. The row of the old maps stands

PIPELINE oil_in_place
  DESCRIPTION 'Oil in the reservoir, from the maps and the logs'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'reservoir', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $contact_m TYPE NUMBER DEFAULT 1420
    DESCRIPTION 'Where oil ends and water begins, in metres below the sea'
  PARAMETER $water TYPE NUMBER DEFAULT 0.25
    DESCRIPTION 'The share of the pores that holds water, not oil'
  PARAMETER $formation_factor TYPE NUMBER DEFAULT 1.32
    DESCRIPTION 'How many cubic metres in the reservoir become one at the surface, where the gas is out of it';

FLOW oil_in_place
  TYPE sql
  SOURCE FILE 'calc/oil_in_place.sql'
  INTO nordhavet.gold.oil_in_place
  KEYS (map_file);
