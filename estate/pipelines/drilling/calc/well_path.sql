-- Where each station of a survey is, by the minimum curvature method.
-- Used by well_paths.sql, which stores the rows of the last SELECT.

-- Each station beside the one above it. Angles in radians from here on.
CREATE TEMP TABLE nordhavet.gold.station AS
SELECT
  well,
  CAST(split_part(attr_uid, '-', -1) AS INT)                          AS station_no,
  md                                                                  AS md_m,
  incl                                                                AS inclination_deg,
  azi                                                                 AS azimuth_deg,
  radians(incl)                                                       AS i2,
  radians(azi)                                                        AS a2,
  LAG(radians(incl)) OVER (PARTITION BY well ORDER BY md)             AS i1,
  LAG(radians(azi))  OVER (PARTITION BY well ORDER BY md)             AS a1,
  md - LAG(md)       OVER (PARTITION BY well ORDER BY md)             AS length_m
FROM nordhavet.bronze.surveys;

-- The angle between the two directions. This form of it also holds where the
-- hole hardly turns, which is nearly everywhere; the usual one, with an arc
-- cosine, loses its digits there.
CREATE TEMP TABLE nordhavet.gold.turn AS
SELECT
  *,
  2 * asin(least(1.0, sqrt(
    power(sin((i2 - i1) / 2), 2) + sin(i1) * sin(i2) * power(sin((a2 - a1) / 2), 2)
  ))) AS angle
FROM nordhavet.gold.station;

-- How far north, east and down the hole went since the station above. The
-- first station has none above it: it is where the hole starts.
CREATE TEMP TABLE nordhavet.gold.step AS
SELECT
  *,
  COALESCE(half * (sin(i1) * cos(a1) + sin(i2) * cos(a2)), 0.0) AS to_north,
  COALESCE(half * (sin(i1) * sin(a1) + sin(i2) * sin(a2)), 0.0) AS to_east,
  COALESCE(half * (cos(i1) + cos(i2)), 0.0)                     AS down
FROM (
  SELECT *, length_m / 2 * CASE WHEN angle < 1e-7 THEN 1.0 ELSE 2 / angle * tan(angle / 2) END AS half
  FROM nordhavet.gold.turn
) t;

SELECT
  s.well,
  s.station_no,
  s.md_m,
  s.inclination_deg,
  s.azimuth_deg,
  p.tvd_m,
  -- Depths are measured from the drill floor. Below the sea is what the wells
  -- have in common, and only the register knows how high the floor was.
  p.tvd_m - CAST(w.kb_m AS DOUBLE)                      AS tvdss_m,
  CAST(o.east_m AS DOUBLE) + p.east_m                   AS east_m,
  CAST(o.north_m AS DOUBLE) + p.north_m                 AS north_m,
  COALESCE(degrees(s.angle) * 30 / s.length_m, 0.0)     AS dogleg_deg_30m
FROM nordhavet.gold.step s
JOIN (
  SELECT
    well,
    station_no,
    SUM(down)     OVER (PARTITION BY well ORDER BY md_m) AS tvd_m,
    SUM(to_east)  OVER (PARTITION BY well ORDER BY md_m) AS east_m,
    SUM(to_north) OVER (PARTITION BY well ORDER BY md_m) AS north_m
  FROM nordhavet.gold.step
) p ON p.well = s.well AND p.station_no = s.station_no
JOIN nordhavet.gold.slots o ON o.well = s.well
LEFT JOIN nordhavet.gold.dim_well w ON w.well_name = s.well;
