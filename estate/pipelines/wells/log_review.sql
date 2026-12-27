-- What comes in:  the same logs as well_logs.sql
-- What it makes:  nordhavet.qc.logs_review_findings, what a petrophysicist looks
--                 through before a log is used, and
--                 nordhavet.qc.rules_on_trial_findings, what our new rules would
--                 have said, had they been in force
--
-- Neither holds a file back, so both can be strict.
--
-- logs_review runs the library's own rules: all of the group Standard, and of
-- the group Extended the two subgroups that are about curves and depths. It
-- keeps every outcome, also of a rule that did not apply, and FINDINGS_HISTORY
-- keeps the findings of earlier runs, so one can see when a fault went away.
--
-- rules_on_trial runs only our own rules that are still in development. A rule
-- that fires on good logs is changed before anyone is stopped by it.
--
-- What to look for, day by day:
--   30 March  the density of NH-21's second log stands still at 2.400 for 15
--             metres. The rule on trial finds it. No rule in force did, and the
--             log was loaded

PIPELINE log_review
  DESCRIPTION 'A closer look at the logs, for the petrophysicist'
  SCHEDULE 'nordhavet_evening'
  BATCH 'nordhavet_daily'
  TAGS 'wells', 'quality'
  LIFECYCLE DEVELOPMENT;

FLOW logs_review
  TYPE qc
  SOURCE nh_files PATH 'landing/wells/logs'
  INTO nordhavet.qc.logs_review
  WITH (
    FORMAT           = 'LAS',
    PACKS            = 'core, las',
    GROUPS           = 'Standard',
    SUBGROUPS        = 'Logs and curves, Well depths',
    MIN_SEVERITY     = 'warning',
    OUTCOMES         = 'all',
    FINDINGS_HISTORY = true
  );

FLOW rules_on_trial
  TYPE qc
  SOURCE nh_files PATH 'landing/wells/logs'
  INTO nordhavet.qc.rules_on_trial
  WITH (
    FORMAT   = 'LAS',
    RULES    = 'rules/nordhavet.yaml',
    BUILT_IN = false,                 -- only ours, not the library's
    TESTS    = 'nordhavet.*',
    STATUS   = 'development'
  );

-- When a fault came, and when it was gone.
SELECT file_path, title, outcome, run
FROM nordhavet.qc.logs_review_findings
WHERE outcome = 'fail'
ORDER BY file_path, title, run;

-- What the rules on trial found, with the first rows it was seen in.
SELECT file_path, title, observed, expected, examples
FROM nordhavet.qc.rules_on_trial_findings
WHERE outcome = 'fail'
ORDER BY file_path, title;
