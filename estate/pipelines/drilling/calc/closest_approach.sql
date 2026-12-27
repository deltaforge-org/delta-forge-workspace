-- How near each well comes to each of the others.
-- Used by well_paths.sql, which stores the rows of the last SELECT.

-- The holes as pieces, straight from one station to the next.
CREATE TEMP TABLE nordhavet.gold.piece AS
SELECT *
FROM (
  SELECT
    well,
    east_m  AS e1, LEAD(east_m)  OVER (PARTITION BY well ORDER BY md_m) AS e2,
    north_m AS n1, LEAD(north_m) OVER (PARTITION BY well ORDER BY md_m) AS n2,
    tvd_m   AS d1, LEAD(tvd_m)   OVER (PARTITION BY well ORDER BY md_m) AS d2
  FROM nordhavet.gold.well_path
) p
WHERE e2 IS NOT NULL;

-- Every station against every piece of the other wells: how far along the piece
-- its nearest point is, 0 at one end and 1 at the other.
CREATE TEMP TABLE nordhavet.gold.foot AS
SELECT
  s.well,
  s.station_no,
  s.md_m,
  s.east_m,
  s.north_m,
  s.tvd_m,
  p.well AS other_well,
  p.e1, p.e2, p.n1, p.n2, p.d1, p.d2,
  greatest(0.0, least(1.0,
    ((s.east_m - p.e1) * (p.e2 - p.e1) + (s.north_m - p.n1) * (p.n2 - p.n1) + (s.tvd_m - p.d1) * (p.d2 - p.d1))
    / (power(p.e2 - p.e1, 2) + power(p.n2 - p.n1, 2) + power(p.d2 - p.d1, 2))
  )) AS part
FROM nordhavet.gold.well_path s
JOIN nordhavet.gold.piece p ON p.well <> s.well
WHERE s.md_m >= $side_by_side_m;

SELECT well, other_well, CAST(distance_m AS DECIMAL(9,2)) AS distance_m, CAST(md_m AS DECIMAL(9,2)) AS md_m
FROM (
  SELECT
    well,
    other_well,
    md_m,
    distance_m,
    ROW_NUMBER() OVER (PARTITION BY well, other_well ORDER BY distance_m, md_m) AS nearest
  FROM (
    SELECT
      well,
      other_well,
      md_m,
      sqrt(
          power(east_m  - (e1 + part * (e2 - e1)), 2)
        + power(north_m - (n1 + part * (n2 - n1)), 2)
        + power(tvd_m   - (d1 + part * (d2 - d1)), 2)
      ) AS distance_m
    FROM nordhavet.gold.foot
  ) d
) r
WHERE nearest = 1;
