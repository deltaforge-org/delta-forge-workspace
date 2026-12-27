-- Each line beside its navigation.
-- Used by line_check.sql, which stores the rows of the last SELECT.

-- How strong each trace is: the root of the mean of its samples squared. The
-- list of samples becomes a row per sample, and those are added up.
CREATE TEMP TABLE nordhavet.gold.strength AS
SELECT df_file_name, energy_source_point, sqrt(AVG(power(CAST(sample AS DOUBLE), 2))) AS amplitude
FROM (
  SELECT df_file_name, energy_source_point, UNNEST(samples) AS sample
  FROM nordhavet.bronze.seismic_traces
) s
GROUP BY df_file_name, energy_source_point;

CREATE TEMP TABLE nordhavet.gold.trace AS
SELECT
  split_part(t.df_file_name, '.', 1)                                                AS line,
  t.energy_source_point                                                             AS shot,
  sqrt(power(t.source_x - n.easting, 2) + power(t.source_y - n.northing, 2))        AS away_m,
  s.amplitude
FROM nordhavet.bronze.seismic_traces t
JOIN nordhavet.gold.strength s
  ON s.df_file_name = t.df_file_name AND s.energy_source_point = t.energy_source_point
LEFT JOIN nordhavet.bronze.shot_points n
  ON n.record_type = 'S'
 AND n.line_name = split_part(t.df_file_name, '.', 1)
 AND CAST(n.point_number AS BIGINT) = t.energy_source_point;

SELECT
  line,
  traces,
  without_position,
  CAST(furthest AS DECIMAL(9,2))        AS furthest_m,
  dead_traces,
  first_dead_shot,
  CAST(mean_amplitude AS DECIMAL(9,1))  AS mean_amplitude,
  CASE
    WHEN without_position > 0 THEN 'no position'
    WHEN furthest > $furthest_m THEN 'moved'
    WHEN dead_traces > 0 THEN 'dead traces'
    ELSE 'good'
  END                                   AS verdict
FROM (
  SELECT
    line,
    COUNT(*)                                            AS traces,
    COUNT(*) - COUNT(away_m)                            AS without_position,
    MAX(away_m)                                         AS furthest,
    COUNT(CASE WHEN amplitude = 0 THEN 1 END)           AS dead_traces,
    MIN(CASE WHEN amplitude = 0 THEN shot END)          AS first_dead_shot,
    AVG(CASE WHEN amplitude > 0 THEN amplitude END)     AS mean_amplitude
  FROM nordhavet.gold.trace
  GROUP BY line
) l;
