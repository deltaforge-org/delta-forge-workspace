-- What comes in:  the traces and the navigation
-- What it makes:  nordhavet.gold.line_check, a row per line: whether it lies where
--                 the vessel was, and whether every trace has a signal
--
-- Both files are right by themselves. That they do not belong together is seen
-- only with one beside the other, and it is best seen before somebody has
-- interpreted the line and put a well on it.
--
-- What to look for, day by day:
--   27 March  NH26-102 has two dead traces, shots 1030 and 1031
--   30 March  NH26-103 lies 75 metres from where the vessel went
--   31 March  it is in its place

PIPELINE line_check
  DESCRIPTION 'Seismic lines held to the navigation'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'seismic', 'quality', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $furthest_m TYPE NUMBER DEFAULT 5
    DESCRIPTION 'A trace further than this from its shot is in the wrong place';

FLOW line_check
  TYPE sql
  SOURCE FILE 'calc/line_check.sql'
  INTO nordhavet.gold.line_check
  KEYS (line)
  WITH (DELETES = 'delete');

-- What to send back to the contractor.
SELECT line, verdict, furthest_m, dead_traces, first_dead_shot
FROM nordhavet.gold.line_check
WHERE verdict <> 'good'
ORDER BY line;
