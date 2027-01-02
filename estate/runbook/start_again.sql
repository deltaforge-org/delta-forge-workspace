-- Start the story again from its first day.
--
-- BEFORE YOU RUN IT: empty the folder `outbox` and deliver 27 March again (the
-- task "Deliver a day"). The script drops every table with its files, deletes
-- what was taken over and what was sent, and takes the delivery over anew.
-- After it, run the batch as on the first day.
--
-- Three things to know, here and in a platform of your own:
--
--   WITH FILES makes a flow forget. What a flow has loaded is kept with its
--   table, so a table that is dropped with its files is loaded from the first
--   file again. One dropped without them comes back as it was.
--
--   A copy has no table to drop. It remembers the files it copied and does not
--   make a copy again because somebody deleted it. RELOAD = 'all' says that it
--   should.
--
--   An export of changes remembers how far it sent its table, and a table that is
--   made anew is another one. The next run does not guess what its receiver has: it
--   stops and says so. Let the batch run, and then run hired_items_to_base by
--   itself with "Full load", which sends every item once more.

DROP DELTA TABLE IF EXISTS nordhavet.bronze.alarms WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.alarms_landing WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.alarms_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.alarms_proof WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.cabins WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.depth_maps WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.depth_maps_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.forecasts_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.forecasts_startdat WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.forecasts_vectors WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.ground_geol WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.ground_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.ground_scpt WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.hire_changes WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.invoice_segments WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.lab_segments WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.licences WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.licences_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.licences_vertices WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.logs WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.logs_header WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.logs_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.order_lines WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.permit_changes WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.production_volumes WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.recording_remarks WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.recording_remarks_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.recording_tools WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.recording_tools_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.recordings WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.recordings_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.seismic_traces WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.seismic_traces_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.sensor_readings WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.shot_points WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.shot_points_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.stock_lists WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.surveys WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.surveys_metadata WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.tank_levels WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.bronze.vibration WITH FILES;

DROP DELTA TABLE IF EXISTS nordhavet.silver.courses WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.exchange_rates WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.goods_receipts WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.health_certificates WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.hired_items WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.invoice_lines WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.invoices WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.lab_results WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.materials WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.patient_numbers WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.price_agreements WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.readings_of_a_weekend WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.spare_parts WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.trips WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.vibration_hourly WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.work_orders WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.work_permits WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.silver.work_permits_dropped WITH FILES;

DROP DELTA TABLE IF EXISTS nordhavet.gold.closest_approach WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.dim_crew WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.dim_date WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.dim_date_owner WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.dim_equipment WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.dim_supplier WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.dim_well WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.event_log WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.fact_production WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.fact_purchases WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.forecast_check WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.ground_strength WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.hired_items_history WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.hired_items_known WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.invoice_match WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.line_check WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.log_check WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.log_inventory WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.net_sand WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.oil_in_place WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.open_commitments WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.osdu_manifest WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.pump_health WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.slots WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.stuck_tools WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.trip_check WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.verdict_log WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.well_licence WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.gold.well_path WITH FILES;

DROP DELTA TABLE IF EXISTS nordhavet.keys.crew WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.keys.equipment WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.keys.material WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.keys.supplier WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.keys.well WITH FILES;

DROP DELTA TABLE IF EXISTS nordhavet.qc.ground_findings WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.logs_findings WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.logs_review_findings WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.rules_on_trial_findings WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.sent_curves WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.sent_hired_items WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.sent_payments WITH FILES;
DROP DELTA TABLE IF EXISTS nordhavet.qc.sent_production WITH FILES;

DROP FOLDER 'landing' IF EXISTS IN ZONE nh_files;
DROP FOLDER 'sent' IF EXISTS IN ZONE nh_files;
DROP FOLDER 'archive' IF EXISTS IN ZONE nh_files;

-- The flow of pipelines/collect/collect_deliveries.sql with RELOAD added.
FLOW deliveries
  TYPE copy
  SOURCE nh_partners PATH '.'
  INTO nh_files PATH 'landing'
  WITH (
    RECURSIVE          = true,
    PRESERVE_STRUCTURE = true,
    OVERWRITE          = true,
    THREADS            = 8,
    RELOAD             = 'all'
  );
