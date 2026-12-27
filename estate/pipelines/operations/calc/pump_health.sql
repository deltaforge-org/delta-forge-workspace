-- How each pump is on the newest day that has all its 24 hours.
-- Used by pump_health.sql, which stores the rows of the last SELECT.

CREATE TEMP TABLE nordhavet.gold.whole_days AS
SELECT pump, CAST(hour_start AS DATE) AS health_day, AVG(rms_mean) AS rms_mean, MAX(bearing_max_c) AS bearing_max_c
FROM nordhavet.silver.vibration_hourly
GROUP BY pump, CAST(hour_start AS DATE)
HAVING COUNT(*) = 24;

CREATE TEMP TABLE nordhavet.gold.this_day AS
SELECT MAX(health_day) AS health_day FROM nordhavet.gold.whole_days;

-- What is usual: the mean of the days before.
CREATE TEMP TABLE nordhavet.gold.usual AS
SELECT w.pump, AVG(w.rms_mean) AS rms_mean
FROM nordhavet.gold.whole_days w
CROSS JOIN nordhavet.gold.this_day t
WHERE w.health_day < t.health_day
GROUP BY w.pump;

CREATE TEMP TABLE nordhavet.gold.alarm_count AS
SELECT a.tag, COUNT(*) AS alarms
FROM nordhavet.bronze.alarms a
CROSS JOIN nordhavet.gold.this_day t
WHERE CAST(a.raised_at AS DATE) = t.health_day
GROUP BY a.tag;

CREATE TEMP TABLE nordhavet.gold.open_order AS
SELECT tag, MIN(work_order_no) AS work_order_no
FROM nordhavet.silver.work_orders
WHERE status IN ('OPEN', 'STARTED') AND df_deleted_at IS NULL
GROUP BY tag;

SELECT
  CAST(w.health_day AS STRING)      AS snapshot,
  w.health_day,
  w.pump,
  CAST(w.rms_mean AS DECIMAL(9,2))  AS rms_mean,
  CAST(u.rms_mean AS DECIMAL(9,2))  AS rms_usual,
  w.bearing_max_c,
  COALESCE(a.alarms, 0)             AS alarms,
  o.work_order_no,
  CASE
    WHEN w.rms_mean > $rms_limit AND o.work_order_no IS NOT NULL THEN 'work order open'
    WHEN w.rms_mean > $rms_limit THEN 'needs a work order'
    WHEN w.rms_mean > 1.25 * u.rms_mean THEN 'watch'
    ELSE 'good'
  END AS verdict
FROM nordhavet.gold.whole_days w
JOIN nordhavet.gold.this_day t ON t.health_day = w.health_day
LEFT JOIN nordhavet.gold.usual u ON u.pump = w.pump
LEFT JOIN nordhavet.gold.alarm_count a ON a.tag = w.pump
LEFT JOIN nordhavet.gold.open_order o ON o.tag = w.pump
ORDER BY w.pump;
