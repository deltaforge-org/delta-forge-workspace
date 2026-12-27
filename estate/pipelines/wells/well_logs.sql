-- What comes in:  landing/wells/logs/<field>/<wellbore>/<run>/*.las, well logs
--                 from the logging contractor
-- What it makes:  nordhavet.qc.logs_findings, what each quality rule came to in
--                 each file,
--                 nordhavet.bronze.logs, a row per depth of every log that passed,
--                 with bronze.logs_metadata and a table per other part, and
--                 sent/approved_logs, the same files for programs that read files
--
-- The first flow loads nothing. It runs the built-in rules of the LAS standard
-- and those of rules/nordhavet.yaml, and gives each version of a file a verdict.
-- The two others take a file only when that very version, byte for byte, was
-- judged below 'errors'. A held file waits, and its last good version stays.
--
-- KEY says that a field, wellbore and run have one log, so in the table a newer
-- file takes the place of an older one. A copy knows files and no keys: in
-- sent/approved_logs both stand, each under its own name.
--
-- What to look for, day by day:
--   27 March  NH-22 says its kelly bushing is at 34.0 m, and the register says
--             30.5. Every depth would be wrong by that much: held
--   30 March  it comes corrected and is loaded. A second log of NH-21 has one
--             gamma ray reading of 412: a warning, which holds nothing
--   31 March  a log of NH-24, which is not in the register: held.
--             runbook/accept_a_held_log.sql shows both ways on from there
--   1 April   the final version of NH-21's first log, under another name. It
--             takes the place of the first

PIPELINE well_logs
  DESCRIPTION 'Well logs: checked, loaded, and the files that passed'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'bronze', 'quality'
  LIFECYCLE DEVELOPMENT;

FLOW logs_check
  TYPE qc
  SOURCE nh_files PATH 'landing/wells/logs'
  INTO nordhavet.qc.logs
  WITH (
    FORMAT      = 'LAS',
    PATH_LAYOUT = '{field}/{wellbore}/{run}/{file}',
    RULES       = 'rules/nordhavet.yaml',
    PARAMETERS  = '{"nordhavet.max_gamma": 250}',   -- in place of the 200 the rule file has
    EXCLUDE     = 'core.file.duplicate_name',       -- a final version may share a name with the first
    EXAMPLES    = 5
  );

FLOW logs
  TYPE subsurface
  SOURCE nh_files PATH 'landing/wells/logs'
  INTO nordhavet.bronze.logs
  CHECKED BY nordhavet.qc.logs HOLD AT 'errors'
  WITH (
    FORMAT          = 'LAS',
    PARTS           = true,
    BLANK_UNDEFINED = true,         -- a log writes -999.25 for no reading: read it as NULL
    PATH_LAYOUT     = '{field}/{wellbore}/{run}/{file}',
    KEY             = 'field, wellbore, run'
  );

FLOW approved_logs
  TYPE copy
  SOURCE nh_files PATH 'landing/wells/logs'
  INTO nh_files PATH 'sent/approved_logs'
  CHECKED BY nordhavet.qc.logs HOLD AT 'errors'
  WITH (FILE_PATTERN = '*.las');

-- What to send back to the contractor: what is wrong, where, and what to do.
SELECT file_path, severity, title, message, observed, expected, examples, remediation
FROM nordhavet.qc.logs_findings
WHERE outcome = 'fail'
ORDER BY file_path, severity;
