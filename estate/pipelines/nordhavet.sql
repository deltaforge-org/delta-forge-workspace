-- When the pipelines run, and which of them run together.
--
-- The pipelines of the estate name the schedule nordhavet_evening and the batch
-- nordhavet_daily, and those of the work permits a second schedule as well. Nobody writes down an order: a pipeline waits for the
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
  -- One mail for the whole evening, when something in it did not succeed after
  -- the last retry, or when it did not run at all. Nobody is mailed of an
  -- evening that went well: NOTIFY_ON ALWAYS would. A Slack or a Teams channel
  -- is told with WEBHOOK '<the name it has under Settings, Notifications>'.
  NOTIFY 'data-platform@nordhavet.example'
  NOTIFY_ON FAILURE
  INACTIVE;

-- As soon as they come: nobody works on the platform without a permit, so a new
-- one is not kept until the evening. When a file of permits lies in the partners'
-- folder and nothing more has come for a minute, it is taken over and loaded:
-- by collect_deliveries first and work_permits after it, the pipelines that name
-- this schedule. What it finds there in the evening is loaded already, and stays
-- as it is.
SCHEDULE permits_arrive
  ON ARRIVAL OF nh_partners PATH 'operations/permits' FILE_PATTERN '*.csv'
  SETTLE_SECONDS 60
  DESCRIPTION 'Work permits, a minute after the last file of a delivery'
  RETRIES 2
  RETRY_DELAY 60
  INACTIVE;

-- On request: all of it, one time. When a pipeline fails, only those that read
-- what it makes are passed over.
BATCH nordhavet_daily
  DESCRIPTION 'The estate of Nordhavet Energy, from delivery to report'
  IGNORE_ERRORS 'archive_deliveries'
  ON_ERROR CONTINUE
  MAX_PARALLEL 4;
