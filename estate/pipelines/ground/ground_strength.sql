-- What comes in:  the layers and the cone readings of the ground investigation
-- What it makes:  nordhavet.gold.ground_strength, how strong each layer of clay
--                 is, at its top and at its base
--
-- An anchor holds by the strength of the clay around it. The cone gives a number
-- every half metre, and the design needs a line: so strong here, and so much
-- stronger for each metre down. calc/ground_strength.sql fits it.
--
-- What to look for, day by day:
--   27 March  one reading under A2 is fifteen times its neighbours: the cone met
--             a stone. It is counted and left out. With it, the clay would seem
--             stronger than it is
--   30 March  nothing changes. The issue of the day was held
--   1 April   A3 is there, and nothing else changed

PIPELINE ground_strength
  DESCRIPTION 'The strength of the clay under each anchor'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'ground', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $cone_factor TYPE NUMBER DEFAULT 17
    DESCRIPTION 'What the resistance of the cone is divided by to get the strength of clay. From laboratory tests; 17 is usual in the North Sea'
  PARAMETER $stone TYPE NUMBER DEFAULT 3
    DESCRIPTION 'A reading this many times the median of its layer is a stone, not clay';

FLOW ground_strength
  TYPE sql
  SOURCE FILE 'calc/ground_strength.sql'
  INTO nordhavet.gold.ground_strength
  KEYS (place, top_m)
  WITH (DELETES = 'delete');
