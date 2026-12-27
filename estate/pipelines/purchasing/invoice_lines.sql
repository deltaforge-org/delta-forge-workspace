-- What comes in:  nordhavet.bronze.invoice_segments, one row per LIN, QTY, PRI
--                 and MOA segment of the invoices
-- What it makes:  nordhavet.silver.invoice_lines, one row per invoice line
--
-- In EDIFACT a line is a run of segments: LIN+10 begins it, and the QTY, PRI
-- and MOA that follow belong to it until the next LIN. Which line a segment
-- belongs to is told only by where it stands. That takes two steps, so it is a
-- calculation, TYPE sql, with its statements written in the flow itself.

PIPELINE invoice_lines
  DESCRIPTION 'Invoice lines put together from their segments'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'purchasing', 'silver', 'edi'
  LIFECYCLE DEVELOPMENT;

FLOW invoice_lines
  TYPE sql
  SOURCE (
    -- Count the LIN segments from the top of each message: that number is the
    -- line a segment belongs to. A temp table lasts as long as the flow runs.
    CREATE TEMP TABLE nordhavet.silver.numbered_segments AS
    SELECT
      df_file_path,
      df_transaction_id,
      df_file_name,
      bgm_2 AS invoice_no,
      df_segment_tag,
      lin_1, lin_3_1, qty_1_2, qty_1_3, pri_1_2, moa_1_1, moa_1_2,
      SUM(CASE WHEN df_segment_tag = 'LIN' THEN 1 ELSE 0 END) OVER (
        PARTITION BY df_file_path, df_transaction_id
        ORDER BY CAST(df_segment_position AS INT)
      ) AS nth_line
    FROM nordhavet.bronze.invoice_segments;

    -- One row per line. An invoice that was sent twice is in two files: the
    -- later file is the one that counts.
    CREATE TEMP TABLE nordhavet.silver.lines_of_files AS
    SELECT
      i.supplier_no,
      s.invoice_no,
      CAST(MAX(s.lin_1) AS INT)                                                  AS line_no,
      MAX(s.lin_3_1)                                                             AS material_no,
      CAST(MAX(s.qty_1_2) AS DECIMAL(18,3))                                      AS quantity,
      MAX(s.qty_1_3)                                                             AS unit,
      CAST(MAX(s.pri_1_2) AS DECIMAL(18,2))                                      AS unit_price,
      CAST(MAX(CASE WHEN s.moa_1_1 = '203' THEN s.moa_1_2 END) AS DECIMAL(18,2)) AS amount,
      DENSE_RANK() OVER (PARTITION BY i.supplier_no, s.invoice_no ORDER BY s.df_file_name DESC) AS newest
    FROM nordhavet.silver.numbered_segments s
    JOIN nordhavet.silver.invoices i ON i.invoice_no = s.invoice_no
    WHERE s.nth_line > 0
    GROUP BY i.supplier_no, s.invoice_no, s.df_file_name, s.df_file_path, s.df_transaction_id, s.nth_line;

    SELECT supplier_no, invoice_no, line_no, material_no, quantity, unit, unit_price, amount
    FROM nordhavet.silver.lines_of_files
    WHERE newest = 1 AND line_no IS NOT NULL
  )
  INTO nordhavet.silver.invoice_lines
  KEYS (supplier_no, invoice_no, line_no);
