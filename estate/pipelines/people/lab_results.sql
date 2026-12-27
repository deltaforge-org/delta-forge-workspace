-- What comes in:  landing/people/laboratory/results_<yyyyMMdd>.hl7, HL7 v2
--                 messages (ORU^R01) from the laboratory, several to a file
-- What it makes:  nordhavet.silver.lab_results, a row per order and test: whether
--                 the result was within its limits
--
-- The value itself is not kept. That a person should see the doctor is all the
-- trip planners may know, so obx_5 is not among the paths and the text of the
-- message is left out.
--
-- With "explode" each segment that repeats is a row. An order (OBR) stands in
-- front of its results (OBX), and the view gives each result the number of the
-- order above it. A result that was corrected is there twice, and the view keeps
-- the one the laboratory reported last.
--
-- What to look for, day by day:
--   31 March  the laboratory corrects a result of 27 March (obx_11 is C). It was
--             too high, and is not any more

PIPELINE lab_results
  DESCRIPTION 'Laboratory results: within their limits or not'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'people', 'silver'
  LIFECYCLE DEVELOPMENT;

FLOW lab_segments
  TYPE hl7
  SOURCE nh_files PATH 'landing/people/laboratory'
  INTO nordhavet.bronze.lab_segments
  COLUMNS (
    msh_7           TIMESTAMP,
    df_message_json EXCLUDE
  )
  WITH (
    ENCODING   = 'iso-8859-1',
    HL7_CONFIG = '{
      "materialized_paths": ["pid_3_1", "obr_3", "obx_3_1", "obx_8", "obx_11"],
      "repeating_segment_mode": "explode"
    }'
  );

CREATE OR REPLACE VIEW nordhavet.bronze.v_lab_results AS
WITH segments AS (
  SELECT
    *,
    last_value(obr_3) IGNORE NULLS OVER (
      PARTITION BY df_file_path, msh_10
      ORDER BY CAST(df_segment_position AS INT)
    ) AS order_no
  FROM nordhavet.bronze.lab_segments
),
results AS (
  SELECT
    *,
    ROW_NUMBER() OVER (PARTITION BY order_no, obx_3_1 ORDER BY msh_7 DESC) AS nth
  FROM segments
  WHERE df_segment_tag = 'OBX'
)
SELECT
  order_no,
  obx_3_1        AS test_code,
  pid_3_1        AS person_no,
  obx_8 <> 'N'   AS outside_limits,
  obx_11 = 'C'   AS corrected,
  msh_7          AS reported_at
FROM results
WHERE nth = 1;

FLOW lab_results
  TYPE table
  SOURCE nordhavet.bronze.v_lab_results
  INTO nordhavet.silver.lab_results
  KEYS (order_no, test_code);
