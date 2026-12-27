-- Oil in the reservoir: rock above the contact, times the share of it that is
-- sand, times the pores in the sand, times the oil in the pores.
-- Used by oil_in_place.sql, which stores the rows of the last SELECT.

-- The two maps laid over each other. Each node stands for the square around it.
CREATE TEMP TABLE nordhavet.gold.column_of_rock AS
SELECT
  t.file                                                    AS map_file,
  t.value                                                   AS top_m,
  greatest(0.0, least(b.value, $contact_m) - t.value)       AS height_m,
  t.spacing_x * t.spacing_y                                 AS area_m2
FROM (
  SELECT
    m.*,
    (MAX(x) OVER () - MIN(x) OVER ()) / (MAX(`column`) OVER () - MIN(`column`) OVER ()) AS spacing_x,
    (MAX(y) OVER () - MIN(y) OVER ()) / (MAX(`row`) OVER () - MIN(`row`) OVER ())       AS spacing_y
  FROM nordhavet.bronze.depth_maps m
  WHERE horizon = 'top'
) t
JOIN nordhavet.bronze.depth_maps b
  ON b.horizon = 'base' AND b.`row` = t.`row` AND b.`column` = t.`column`
WHERE t.value IS NOT NULL AND b.value IS NOT NULL;

-- What the wells say of the rock, all logs taken together: a metre of sand
-- counts the same in each.
CREATE TEMP TABLE nordhavet.gold.sand AS
SELECT
  CAST(SUM(net_m) AS DOUBLE) / CAST(SUM(gross_m) AS DOUBLE)                 AS net_to_gross,
  SUM(CAST(net_m AS DOUBLE) * CAST(porosity AS DOUBLE)) / CAST(SUM(net_m) AS DOUBLE) AS porosity
FROM nordhavet.gold.net_sand;

SELECT
  r.map_file,
  CAST($contact_m AS DECIMAL(9,2))                          AS contact_m,
  CAST(r.crest_m AS DECIMAL(9,2))                           AS crest_m,
  CAST(r.rock_m3 / 1e6 AS DECIMAL(12,3))                    AS rock_million_m3,
  CAST(s.net_to_gross AS DECIMAL(6,4))                      AS net_to_gross,
  CAST(s.porosity AS DECIMAL(6,4))                          AS porosity,
  CAST(
    r.rock_m3 * s.net_to_gross * s.porosity * (1 - $water) / $formation_factor / 1e6
  AS DECIMAL(12,3))                                         AS oil_million_sm3
FROM (
  SELECT map_file, MIN(top_m) AS crest_m, SUM(height_m * area_m2) AS rock_m3
  FROM nordhavet.gold.column_of_rock
  GROUP BY map_file
) r
CROSS JOIN nordhavet.gold.sand s;
