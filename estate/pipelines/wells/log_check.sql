-- What comes in:  the logs as they were delivered and the recordings they were
--                 made from
-- What it makes:  nordhavet.gold.log_check, a row per log and curve: at how many
--                 depths the two do not say the same, and
--                 nordhavet.gold.stuck_tools, where the tools hung in the hole
--
-- A rule can say that a value is unlikely. Only the recording says what it was.
--
-- What to look for, day by day:
--   27 March  the log of NH-21 is as it was recorded. That of NH-22 was held, so
--             there is nothing to compare
--   30 March  NH-21, second run: the log says 412 at 1622.5 m, and the tool read
--             41.2. And from 1640 to 1654.5 m the cable pulled as it does when
--             the tools are stuck: the density stood still there because they did
--   1 April   the final log of NH-21's first run has another density than the
--             recording, by the same amount at every depth: it was calibrated
--             once more. That is no fault, but somebody should have said so

PIPELINE log_check
  DESCRIPTION 'The delivered logs held to what the tools recorded'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'quality', 'gold'
  LIFECYCLE DEVELOPMENT
  PARAMETER $gamma_off TYPE NUMBER DEFAULT 0.5
    DESCRIPTION 'From this difference on two gamma ray readings are not the same, in GAPI'
  PARAMETER $density_off TYPE NUMBER DEFAULT 0.005
    DESCRIPTION 'From this difference on two densities are not the same, in g/cm3'
  PARAMETER $overpull_kn TYPE NUMBER DEFAULT 3
    DESCRIPTION 'Tools are stuck where the cable pulls this much more than it usually does in the run, in kN';

FLOW log_check
  TYPE sql
  SOURCE (
    CREATE TEMP TABLE nordhavet.gold.both AS
    SELECT l.wellbore, l.run, l.df_file_name AS file_name, 'GR' AS curve,
           l.dept, abs(l.gr - r.gr) AS off, $gamma_off AS allowed
    FROM nordhavet.bronze.logs l
    JOIN nordhavet.bronze.recordings r
      ON r.field = l.field AND r.wellbore = l.wellbore AND r.run = l.run AND r.tdep = l.dept
    WHERE l.gr IS NOT NULL
    UNION ALL
    SELECT l.wellbore, l.run, l.df_file_name, 'RHOB',
           l.dept, abs(l.rhob - r.rhob), $density_off
    FROM nordhavet.bronze.logs l
    JOIN nordhavet.bronze.recordings r
      ON r.field = l.field AND r.wellbore = l.wellbore AND r.run = l.run AND r.tdep = l.dept
    WHERE l.rhob IS NOT NULL;

    SELECT
      wellbore,
      run,
      file_name,
      curve,
      COUNT(*)                                                              AS depths,
      COUNT(CASE WHEN off > allowed THEN 1 END)                             AS depths_off,
      CAST(MAX(off) AS DECIMAL(9,3))                                        AS largest_difference,
      CAST(MIN(CASE WHEN off > allowed THEN dept END) AS DECIMAL(9,2))      AS first_off_m,
      CAST(MAX(CASE WHEN off > allowed THEN dept END) AS DECIMAL(9,2))      AS last_off_m
    FROM nordhavet.gold.both
    GROUP BY wellbore, run, file_name, curve
  )
  INTO nordhavet.gold.log_check
  KEYS (wellbore, run, curve)
  WITH (DELETES = 'delete');

FLOW stuck_tools
  TYPE sql
  SOURCE (
    CREATE TEMP TABLE nordhavet.gold.usual_pull AS
    SELECT field, wellbore, run, median(tens) AS pull_kn
    FROM nordhavet.bronze.recordings
    GROUP BY field, wellbore, run;

    SELECT
      r.wellbore,
      r.run,
      CAST(MIN(r.tdep) AS DECIMAL(9,2))   AS from_m,
      CAST(MAX(r.tdep) AS DECIMAL(9,2))   AS to_m,
      CAST(MAX(r.tens) AS DECIMAL(9,2))   AS highest_pull_kn
    FROM nordhavet.bronze.recordings r
    JOIN nordhavet.gold.usual_pull u
      ON u.field = r.field AND u.wellbore = r.wellbore AND u.run = r.run
    WHERE r.tens > u.pull_kn + $overpull_kn
    GROUP BY r.wellbore, r.run
  )
  INTO nordhavet.gold.stuck_tools
  KEYS (wellbore, run)
  WITH (DELETES = 'delete');

-- What to ask the logging contractor about.
SELECT wellbore, run, file_name, curve, depths_off, depths, largest_difference, first_off_m, last_off_m
FROM nordhavet.gold.log_check
WHERE depths_off > 0
ORDER BY wellbore, run, curve;
