-- Which files were loaded, which are held, and why?
--
-- Every flow keeps a row for each file it has seen. A held file is one that did
-- not read as it should; what the table had of it before is still there.

SELECT relative_path, state, loaded_rows, reason FROM flow_files('nordhavet.bronze.order_lines') ORDER BY relative_path;

SELECT relative_path, state, loaded_rows, reason FROM flow_files('nordhavet.bronze.sensor_readings') WHERE state <> 'loaded';

-- What a flow did to the columns of its table, and why.
SELECT * FROM flow_changes('nordhavet.bronze.order_lines');
