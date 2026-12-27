-- When the pipelines run, and which of them run together.
--
-- The pipelines of the estate name the schedule nordhavet_evening and the batch
-- nordhavet_daily. Nobody writes down an order: a pipeline waits for the
-- ones that make what it reads, and the others run side by side. Ask for the
-- order with:
--   deltaforge-cli batch plan nordhavet_daily --workspace <your workspace>

-- By the clock, once a person has made it ACTIVE: every working day at 20:00
-- in Oslo, summer and winter, when the files of the day and the exchange rates
-- are out.
SCHEDULE nordhavet_evening
  CRON '0 20 * * 1-5'
  TIMEZONE 'Europe/Oslo'
  DESCRIPTION 'The estate of Nordhavet Energy, every working day'
  RETRIES 2
  RETRY_DELAY 300
  TIMEOUT 3600
  MAX_WAVE_CONCURRENT 4
  ON_ERROR CONTINUE
  INACTIVE;

-- On request: all of it, one time. When a pipeline fails, only those that read
-- what it makes are passed over.
BATCH nordhavet_daily
  DESCRIPTION 'The estate of Nordhavet Energy, from delivery to report'
  IGNORE_ERRORS 'archive_deliveries'
  ON_ERROR CONTINUE
  MAX_PARALLEL 4;
