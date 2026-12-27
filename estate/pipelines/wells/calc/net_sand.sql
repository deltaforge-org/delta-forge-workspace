-- Sand and pores along each log.
-- Used by net_sand.sql, which stores the rows of the last SELECT.

-- Between two stations of the survey: how many metres down a metre of hole is.
CREATE TEMP TABLE nordhavet.gold.slope AS
SELECT well, md_m AS from_m, next_md_m AS to_m, (next_tvd_m - tvd_m) / (next_md_m - md_m) AS down
FROM (
  SELECT
    well,
    md_m,
    tvd_m,
    LEAD(md_m)  OVER (PARTITION BY well ORDER BY md_m) AS next_md_m,
    LEAD(tvd_m) OVER (PARTITION BY well ORDER BY md_m) AS next_tvd_m
  FROM nordhavet.gold.well_path
) s
WHERE next_md_m IS NOT NULL;

-- Each depth of each log with what it says of the rock. Readings from where the
-- tools were stuck say nothing.
CREATE TEMP TABLE nordhavet.gold.rock AS
SELECT
  l.field,
  l.wellbore,
  l.run,
  l.df_file_name                                                            AS file_name,
  $depth_step_m * s.down                                                    AS thickness_m,
  greatest(0.0, least(1.0, (l.gr - $clean_gamma) / ($shale_gamma - $clean_gamma))) AS gamma_index,
  (2.65 - l.rhob) / (2.65 - 1.0)                                            AS porosity   -- quartz, and water in the pores
FROM nordhavet.bronze.logs l
JOIN nordhavet.gold.slope s
  ON s.well = l.wellbore AND l.dept >= s.from_m AND l.dept < s.to_m
LEFT JOIN nordhavet.gold.stuck_tools t
  ON t.wellbore = l.wellbore AND t.run = l.run AND l.dept BETWEEN t.from_m AND t.to_m
WHERE t.wellbore IS NULL;

-- Shale by the formula of Larionov for young rock, such as that of the North Sea.
CREATE TEMP TABLE nordhavet.gold.sand_or_not AS
SELECT
  *,
  0.083 * (power(2.0, 3.7 * gamma_index) - 1) <= $most_shale AND porosity >= $least_porosity AS is_sand
FROM nordhavet.gold.rock;

SELECT
  field,
  wellbore,
  run,
  file_name,
  CAST(gross AS DECIMAL(9,2))                 AS gross_m,
  CAST(net AS DECIMAL(9,2))                   AS net_m,
  CAST(net / gross AS DECIMAL(6,3))           AS net_to_gross,
  CAST(pores / NULLIF(net, 0) AS DECIMAL(6,3)) AS porosity
FROM (
  SELECT
    field,
    wellbore,
    run,
    file_name,
    SUM(thickness_m)                                              AS gross,
    SUM(CASE WHEN is_sand THEN thickness_m ELSE 0 END)            AS net,
    SUM(CASE WHEN is_sand THEN thickness_m * porosity ELSE 0 END) AS pores
  FROM nordhavet.gold.sand_or_not
  GROUP BY field, wellbore, run, file_name
) n;
