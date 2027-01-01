-- What ran, when, for how long, and what failed?
--
-- The catalog keeps every run of a pipeline and every fire of a schedule. A name
-- narrows the answer to one of them, and the number is how many days back it goes.

-- The evenings of the last two weeks. An evening that is missing here did not run
-- at all: the schedule was off, or the control plane was down.
SELECT fired_at, status, pipelines, succeeded, failed, skipped, duration_ms / 60000.0 AS minutes
FROM schedule_runs('nordhavet_evening', 14)
ORDER BY fired_at DESC;

-- What failed in the last week, and with which message. A pipeline that was only
-- left out because one before it failed is not the place to look.
SELECT pipeline, ended_at, retries, error
FROM pipeline_runs(NULL, 7)
WHERE status IN ('failed', 'timed_out')
ORDER BY ended_at DESC;

-- What started the runs of the work permits: the files that had come.
SELECT fired_at, status, cause
FROM schedule_runs('permits_arrive', 7)
ORDER BY fired_at DESC;

-- Which pipelines take the most time?
SELECT pipeline, count(*) AS runs, avg(duration_ms) / 1000.0 AS seconds, max(duration_ms) / 1000.0 AS longest
FROM pipeline_runs(NULL, 30)
WHERE status = 'success'
GROUP BY pipeline
ORDER BY seconds DESC;
