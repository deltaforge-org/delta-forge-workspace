-- What comes in:  the logs that were loaded and what the rules said of them
-- What it makes:  nordhavet.gold.log_inventory, a row per wellbore and run: what
--                 it covers, and how many warnings it carries
--
-- The logs are the largest table we have: a row for every reading. A new log is
-- no reason to go through all of them again. REFRESH = 'changed' works out the
-- wellbores and runs that a change of the two tables reaches, by the KEYS, and
-- leaves the others as they are. It follows a change through one SELECT, so what
-- would be a temp table elsewhere is a WITH here.

PIPELINE log_inventory
  DESCRIPTION 'Which logs we have, from where to where'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'gold'
  LIFECYCLE DEVELOPMENT;

FLOW log_inventory
  TYPE sql
  SOURCE (
    WITH log_warnings AS (
      SELECT split_part(replace(file_path, '\', '/'), '/', -1) AS file_name, COUNT(*) AS warnings
      FROM nordhavet.qc.logs_findings
      WHERE outcome = 'fail' AND severity = 'warning'
      GROUP BY 1
    )
    SELECT
      l.field,
      l.wellbore,
      l.run,
      l.df_file_name                              AS file_name,
      CAST(MIN(l.dept) AS DECIMAL(9,2))           AS top_m,
      CAST(MAX(l.dept) AS DECIMAL(9,2))           AS base_m,
      COUNT(*)                                    AS depths,
      COUNT(l.nphi)                               AS porosity_readings,
      CAST(AVG(l.gr) AS DECIMAL(9,2))             AS gamma_mean,
      CAST(AVG(l.rhob) AS DECIMAL(9,3))           AS density_mean,
      COALESCE(MAX(w.warnings), 0)                AS warnings
    FROM nordhavet.bronze.logs l
    LEFT JOIN log_warnings w ON w.file_name = l.df_file_name
    GROUP BY l.field, l.wellbore, l.run, l.df_file_name
  )
  INTO nordhavet.gold.log_inventory
  KEYS (field, wellbore, run)
  WITH (REFRESH = 'changed');
