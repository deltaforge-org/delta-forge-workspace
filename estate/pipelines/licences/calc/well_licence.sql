-- Which licence each station of each well is inside.
-- Used by well_licence.sql, which stores the rows of the last SELECT.

-- The borders, a row per side: from one corner to the next of the same ring.
CREATE TEMP TABLE nordhavet.gold.border AS
SELECT *
FROM (
  SELECT
    record_index,
    x AS x1, LEAD(x) OVER (PARTITION BY record_index, part_index ORDER BY point_index) AS x2,
    y AS y1, LEAD(y) OVER (PARTITION BY record_index, part_index ORDER BY point_index) AS y2
  FROM nordhavet.bronze.licences_vertices
) v
WHERE x2 IS NOT NULL;

-- Go from the station straight east and count the borders on the way. An odd
-- number means it is inside. A licence with a hole in it needs nothing more:
-- the border of the hole is one border more to cross.
CREATE TEMP TABLE nordhavet.gold.inside AS
SELECT p.well, p.md_m, b.record_index
FROM nordhavet.gold.well_path p
JOIN nordhavet.gold.border b
  ON (b.y1 > p.north_m) <> (b.y2 > p.north_m)
 AND p.east_m < b.x1 + (p.north_m - b.y1) / (b.y2 - b.y1) * (b.x2 - b.x1)
GROUP BY p.well, p.md_m, b.record_index
HAVING COUNT(*) % 2 = 1;

SELECT
  i.well,
  l.licence,
  l.holder,
  CAST(MIN(i.md_m) AS DECIMAL(9,2)) AS from_md_m,
  CAST(MAX(i.md_m) AS DECIMAL(9,2)) AS to_md_m
FROM nordhavet.gold.inside i
JOIN nordhavet.bronze.licences l ON l.record_index = i.record_index
GROUP BY i.well, l.licence, l.holder;
