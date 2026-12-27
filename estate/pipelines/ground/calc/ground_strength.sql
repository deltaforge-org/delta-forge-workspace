-- The strength of each layer of clay, as a line through the cone's readings.
-- Used by ground_strength.sql, which stores the rows of the last SELECT.

-- What the ground above each depth weighs, in kPa. The cone feels it as well,
-- and it is no part of the strength.
CREATE TEMP TABLE nordhavet.gold.overburden AS
SELECT
  c.loca_id,
  c.scpt_dpth                                                             AS depth_m,
  SUM((least(c.scpt_dpth, g.geol_base) - g.geol_top) * g.geol_bwgt)       AS weight_kpa
FROM nordhavet.bronze.ground_scpt c
JOIN nordhavet.bronze.ground_geol g
  ON g.loca_id = c.loca_id AND g.geol_top < c.scpt_dpth
GROUP BY c.loca_id, c.scpt_dpth;

-- Each reading in clay, with its strength and the median of its layer.
CREATE TEMP TABLE nordhavet.gold.reading AS
SELECT
  c.loca_id,
  g.geol_top,
  g.geol_base,
  CAST(c.scpt_dpth AS DOUBLE)                                             AS depth_m,
  CAST(c.scpt_res AS DOUBLE)                                              AS resistance,
  (CAST(c.scpt_res AS DOUBLE) * 1000 - CAST(o.weight_kpa AS DOUBLE)) / $cone_factor AS strength_kpa
FROM nordhavet.bronze.ground_scpt c
JOIN nordhavet.bronze.ground_geol g
  ON g.loca_id = c.loca_id AND c.scpt_dpth >= g.geol_top AND c.scpt_dpth < g.geol_base
JOIN nordhavet.gold.overburden o
  ON o.loca_id = c.loca_id AND o.depth_m = c.scpt_dpth
WHERE g.geol_leg = 'CLAY';

CREATE TEMP TABLE nordhavet.gold.usual_reading AS
SELECT loca_id, geol_top, COUNT(*) AS readings, median(resistance) AS resistance
FROM nordhavet.gold.reading
GROUP BY loca_id, geol_top;

-- The line, by least squares.
SELECT
  place,
  CAST(top AS DECIMAL(9,2))                         AS top_m,
  CAST(base AS DECIMAL(9,2))                        AS base_m,
  readings,
  readings - kept                                   AS stones,
  CAST(at_zero + a_metre * top AS DECIMAL(9,1))     AS strength_top_kpa,
  CAST(at_zero + a_metre * base AS DECIMAL(9,1))    AS strength_base_kpa,
  CAST(weakest AS DECIMAL(9,1))                     AS weakest_kpa
FROM (
  SELECT
    r.loca_id                                       AS place,
    CAST(r.geol_top AS DOUBLE)                      AS top,
    CAST(MAX(r.geol_base) AS DOUBLE)                AS base,
    MAX(u.readings)                                 AS readings,
    COUNT(*)                                        AS kept,
    regr_slope(r.strength_kpa, r.depth_m)           AS a_metre,
    regr_intercept(r.strength_kpa, r.depth_m)       AS at_zero,
    MIN(r.strength_kpa)                             AS weakest
  FROM nordhavet.gold.reading r
  JOIN nordhavet.gold.usual_reading u ON u.loca_id = r.loca_id AND u.geol_top = r.geol_top
  WHERE r.resistance <= $stone * u.resistance
  GROUP BY r.loca_id, r.geol_top
) l;
