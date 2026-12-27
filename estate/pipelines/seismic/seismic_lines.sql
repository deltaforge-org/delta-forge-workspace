-- What comes in:  landing/subsurface/seismic/lines/*.sgy, the lines of a seismic
--                 survey, in SEG-Y, and
--                 landing/subsurface/seismic/navigation/*.p190, where the vessel
--                 was at every shot, in P1/90
-- What it makes:  nordhavet.bronze.seismic_traces, a row per trace, and
--                 nordhavet.bronze.shot_points, a row per shot
--
-- A trace is what one shot sent back: 200 readings, one every two milliseconds.
-- They stay together, as a list in the column samples, beside the 90 numbers of
-- the trace's header. The reader has done the header's arithmetic already: a
-- position that is written times ten comes out in metres.
--
-- What to look for, day by day:
--   27 March  two of the four lines, and the navigation of all four
--   30 March  the two others
--   31 March  one line again, with the positions corrected. It has the same name,
--             so its traces take the place of the ones before

PIPELINE seismic_lines
  DESCRIPTION 'Seismic lines and where they were shot'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'seismic', 'bronze'
  LIFECYCLE DEVELOPMENT;

FLOW seismic_traces
  TYPE subsurface
  SOURCE nh_files PATH 'landing/subsurface/seismic/lines'
  INTO nordhavet.bronze.seismic_traces
  WITH (
    FORMAT = 'SEGY',
    PARTS  = false
  );

FLOW shot_points
  TYPE subsurface
  SOURCE nh_files PATH 'landing/subsurface/seismic/navigation'
  INTO nordhavet.bronze.shot_points
  WITH (
    FORMAT = 'UKOOA',
    PARTS  = false
  );
