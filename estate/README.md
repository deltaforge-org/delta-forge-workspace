# The estate of Nordhavet Energy

A complete data platform, written as DeltaForge pipelines. Every load in it is a
`FLOW`: you say what comes in, what table it makes and what is special about it,
and the engine does the rest.

Nordhavet Energy is made up. It runs an oil platform, and its data comes from
where such a company's data comes from: an old ERP, suppliers, a warehouse,
instruments, a maintenance system, the company doctor, a laboratory and a central
bank. Those who look into the ground deliver as well: drillers, logging and seismic
contractors, geologists, a reservoir simulator and the licensing authority. The
files behave as real ones do. They come late, come twice, are cut short, get a new
column on a Tuesday.

You can read all of it without installing anything, and run all of it on your own
computer.

## Open it

```
git clone https://github.com/deltaforge-org/delta-forge-workspace.git
code delta-forge-workspace/estate
```

VS Code suggests the DeltaForge extension. It colours the SQL, explains a setting
when you point at it, and completes what you type.

Read these six first, in this order. Each begins with what comes in, what it
makes, and what to look for day by day.

1. [pipelines/purchasing/orders.sql](pipelines/purchasing/orders.sql): files into a table, with every column typed
2. [pipelines/purchasing/suppliers.sql](pipelines/purchasing/suppliers.sql): a dimension that remembers what a supplier was before
3. [pipelines/purchasing/fact_purchases.sql](pipelines/purchasing/fact_purchases.sql): a fact table that takes only what changed
4. [pipelines/purchasing/match_invoices.sql](pipelines/purchasing/match_invoices.sql): a calculation in a script of its own, kept up to date by key
5. [pipelines/wells/well_logs.sql](pipelines/wells/well_logs.sql): files that are checked by rules before they are loaded
6. [pipelines/drilling/well_paths.sql](pipelines/drilling/well_paths.sql): from a survey to where a well is in the ground, and how near it comes to the next

## Run it

You need a DeltaForge installation you can sign in to, and its command line. The
version has to be newer than 1.8.0, which has no `TYPE sql`, no `TYPE calendar`,
no `DELETE_WHEN`, `TRUNCATE_WHEN` or `IGNORE_NULLS`, no `DATASETS`, `REFRESH`,
`SOURCE_CHANGES` or `FOLDER_COLUMNS`, and no
`PARTITIONED BY`, `CLUSTER BY`, `COMMENT`, `NOT NULL`, `TBLPROPERTIES` or
`CONSTRAINT` in a flow.

1. **Say where you cloned it.** Write your folder in the place of
   `C:/nordhavet/estate` in [setup/1_zones.sql](setup/1_zones.sql).

2. **Set up the zones, the schemas and the bank's API.**

   ```
   deltaforge-cli run setup/1_zones.sql
   deltaforge-cli run setup/2_schemas.sql
   deltaforge-cli run setup/3_exchange_rates_api.sql
   ```

3. **Import the pipelines.** In the app, open **Workspaces**, add this repository
   (or a fork of your own), choose **Scan**, and import the files below
   `estate/pipelines` and `estate/checks`. Leave the ones in `runbook` out: a
   person runs those, one at a time. The folder `sftp` needs an SFTP server of
   yours and the folder `database` a PostgreSQL: the first file of each says how
   to set it up.

4. **Deliver the first day.** The task **Deliver a day** in VS Code
   (*Terminal, Run Task*) copies a day's files into `outbox`, as the partners would.
   Or do it yourself:

   ```
   xcopy deliveries\2026-03-27 outbox /E /I /Y          Windows
   mkdir -p outbox && cp -R deliveries/2026-03-27/. outbox/     macOS and Linux
   ```

5. **Look at the plan, then run it.** Nobody wrote the order down. It comes from
   what each pipeline reads and writes.

   ```
   deltaforge-cli batch plan nordhavet_daily --workspace <your workspace>
   deltaforge-cli batch run nordhavet_daily --workspace <your workspace> --wait
   ```

6. **Check the result.** Each check compares tables with rows that were worked out
   without DeltaForge, and stops at the first that differs.

   ```
   deltaforge-cli pipeline run check_purchasing --workspace <your workspace> --param day=2026-03-27 --wait
   ```

   The others are `check_finance`, `check_operations`, `check_people`,
   `check_wells`, `check_drilling`, `check_reservoir`, `check_seismic`,
   `check_licences`, `check_ground`, `check_deliver`, and from 31 March on
   `check_new_columns`.

7. **Deliver the next day** and go on from step 5. Run the batch twice on the same
   day as well: the second run changes nothing.

8. **Let it run by itself.** [pipelines/nordhavet.sql](pipelines/nordhavet.sql) has two
   schedules, both `INACTIVE`: one by the clock, every working day at 20:00, and one
   that starts when a file of work permits arrives. Make the second `ACTIVE`, scan the
   repository, deliver a day, and look at the runs a minute later.

## The four days

Take them in order: 27, 30 and 31 March and 1 April 2026.

**In the office and on the platform**

| Day | What happens | Where |
| --- | --- | --- |
| Fri 27 March | Everything is loaded for the first time. A well log gives the wrong height for its rig and is held | all, `wells/well_logs` |
| Mon 30 March | A quantity reads `1O`, with the letter O: the order file is held. The equipment register is cut in the middle of a value: held. A sensor's test bench writes to the wrong folder and is left out. An invoice is sent twice and counted once. Pump B begins to shake. A hired lift goes back to its owner. A spare part comes aboard and is used before Monday. A work permit that ended before it began comes right. A third storage tank is taken in use | `purchasing/orders`, `operations/equipment`, `operations/sensor_readings`, `purchasing/supplier_invoices`, `operations/pump_health`, `operations/hired_items`, `operations/spare_parts`, `operations/work_permits`, `operations/tank_levels` |
| Tue 31 March | The order file comes corrected and is loaded. Two sources have a new column, and their tables get it. A supplier is gone and a new one comes. A file of readings and one of invoices are cut: held. A log comes of a well nobody has registered: held. A scanner that had no network sends what it read on Saturday, after Monday's changes. Sunday's list of the store room turns up after Monday's. Another platform's work permits lie among ours: held. The gauge of a tank stood wrong on Monday, and its file comes again | `purchasing/orders`, `operations/alarms`, `purchasing/suppliers`, `operations/sensor_readings`, `wells/well_logs`, `operations/hired_items`, `operations/spare_parts`, `operations/work_permits`, `operations/tank_levels` |
| Wed 1 April | The cut files come whole. An old order file is corrected: one price changes and one line goes, and nothing else is touched. The supplier register is cut to a third, and nobody is taken out for it. New prices apply. The allocation system sends a column nobody told us of: held, since those numbers go to the authorities. The quarter is over, and the register of work permits begins anew | `purchasing/fact_purchases`, `purchasing/suppliers`, `purchasing/price_agreements`, `operations/production_volumes`, `operations/work_permits` |

**In the ground**

| Day | What happens | Where |
| --- | --- | --- |
| Fri 27 March | NH-24 is being drilled and passes 10 metres from an old well. Two traces of a seismic line are dead. The simulator has one of two wells nine percent too high | `drilling/well_paths`, `seismic/line_check`, `reservoir/forecast_check` |
| Mon 30 March | A survey has two digits swapped, and the hole seems to bend as no drill string can. A seismic line lies 75 metres from where the vessel went. A log says 412 where the tool recorded 41.2, and another part of it was read while the tools were stuck. An investigation of the seabed has a place in the wrong unit: held | `drilling/well_paths`, `seismic/line_check`, `wells/log_check`, `ground/ground` |
| Tue 31 March | The survey and the line come corrected. New maps have less rock above the oil's lower edge, and there is less oil for it. The simulator is right for both wells | `reservoir/oil_in_place`, `reservoir/forecast_check` |
| Wed 1 April | NH-24 is finished, and its last 90 metres are in the licence of another company. A new map of the licences comes, with one less on it. The investigation of the seabed is right | `licences/well_licence`, `licences/licences`, `ground/ground_strength` |

## Find an example

**By what comes in**

| Source | File |
| --- | --- |
| CSV | [orders](pipelines/purchasing/orders.sql) (old ERP, comma decimals), [equipment](pipelines/operations/equipment.sql) (escaped quotes), [crew](pipelines/people/crew.sql) |
| Excel | [price_agreements](pipelines/purchasing/price_agreements.sql) |
| XML in a zip archive | [materials](pipelines/purchasing/materials.sql) |
| JSON with lists in it | [goods_receipts](pipelines/purchasing/goods_receipts.sql) |
| JSON lines | [alarms](pipelines/operations/alarms.sql) |
| Parquet, Avro, ORC | [vibration](pipelines/operations/vibration.sql), [work_orders](pipelines/operations/work_orders.sql), [production_volumes](pipelines/operations/production_volumes.sql) |
| Protobuf | [sensor_readings](pipelines/operations/sensor_readings.sql) |
| EDIFACT | [supplier_invoices](pipelines/purchasing/supplier_invoices.sql) |
| HL7 v2 and FHIR | [lab_results](pipelines/people/lab_results.sql), [health_certificates](pipelines/people/health_certificates.sql) |
| Well logs (LAS) | [well_logs](pipelines/wells/well_logs.sql), [log_review](pipelines/wells/log_review.sql) |
| Recordings of logging tools (DLIS) | [recordings](pipelines/wells/recordings.sql) |
| Directional surveys (WITSML) | [surveys](pipelines/drilling/surveys.sql) |
| Seismic and its navigation (SEG-Y, P1/90) | [seismic_lines](pipelines/seismic/seismic_lines.sql) |
| Depth maps (ZMAP+) | [maps](pipelines/reservoir/maps.sql) |
| Reservoir simulation (ECLIPSE) | [forecasts](pipelines/reservoir/forecasts.sql) |
| A map with areas (shapefile, zipped) | [licences](pipelines/licences/licences.sql) |
| Ground investigations (AGS4) | [ground](pipelines/ground/ground.sql) |
| An API, which the flow asks itself | [exchange_rates](pipelines/finance/exchange_rates.sql) |
| CSV on an SFTP server | [water_samples](sftp/water_samples.sql), which needs a server of yours and is not in the daily batch |
| A database | [stock_moves](database/stock_moves.sql), which needs a PostgreSQL of yours and is not in the daily batch |
| A table, a view | [fact_purchases](pipelines/purchasing/fact_purchases.sql), [vibration_hourly](pipelines/operations/vibration_hourly.sql), [event_log](pipelines/operations/event_log.sql) |
| Nothing, the engine makes it | [calendar](pipelines/finance/calendar.sql), [owner_calendar](pipelines/finance/owner_calendar.sql) |

**By what should happen to the rows**

| You want | File |
| --- | --- |
| A row per key, updated when it changes | [goods and materials](pipelines/purchasing/materials.sql), [courses](pipelines/people/courses.sql) |
| Only rows that are new, never a change | [goods_receipts](pipelines/purchasing/goods_receipts.sql) |
| Only changes, never a new row | [trips](pipelines/people/trips.sql) |
| Every row that was ever different | [verdict_log](pipelines/purchasing/verdict_log.sql) |
| Every earlier version of a row | [suppliers](pipelines/purchasing/suppliers.sql), [crew](pipelines/people/crew.sql) |
| A source that sends only its changes, deletes among them | [hired_items](pipelines/operations/hired_items.sql) |
| A source that sends only the values that changed | [work_permits](pipelines/operations/work_permits.sql) |
| A database that says itself which rows changed or were deleted | [stock_moves](database/stock_moves.sql) |
| A source that says when it was emptied | [work_permits](pipelines/operations/work_permits.sql) |
| A source that sends all of it every day, where the newest list says what is gone | [spare_parts](pipelines/operations/spare_parts.sql) |
| A history dated by when something happened, not by when it was loaded | [hired_items](pipelines/operations/hired_items.sql) |
| A history that also keeps what was known before a correction | [hired_items](pipelines/operations/hired_items.sql) |
| What is gone to be marked | [materials](pipelines/purchasing/materials.sql), [work_orders](pipelines/operations/work_orders.sql) |
| The newest file to replace all before it | [price_agreements](pipelines/purchasing/price_agreements.sql) |
| The table to follow its folder, deletions too | [sensor_readings](pipelines/operations/sensor_readings.sql) |
| The whole table replaced | [open_commitments](pipelines/purchasing/open_commitments.sql) |
| One day replaced, the others kept | [pump_health](pipelines/operations/pump_health.sql) |
| Only what a change reaches worked out again | [log_inventory](pipelines/wells/log_inventory.sql) |
| Number keys that facts and dimensions share | [suppliers](pipelines/purchasing/suppliers.sql), [fact_purchases](pipelines/purchasing/fact_purchases.sql) |
| Two sources in one table | [trips](pipelines/people/trips.sql), [event_log](pipelines/operations/event_log.sql) |
| One source in several tables | [recordings](pipelines/wells/recordings.sql), [ground](pipelines/ground/ground.sql) |
| A column that only the folder of a file gives | [tank_levels](pipelines/operations/tank_levels.sql) |
| Rows that stay when their source has been replaced | [oil_in_place](pipelines/reservoir/oil_in_place.sql) |
| A large table with a part for each day | [sensor_readings](pipelines/operations/sensor_readings.sql) |
| A large table that is asked about one thing at a time | [event_log](pipelines/operations/event_log.sql) |
| A table that says what it holds, and takes no row without its number | [wells](pipelines/wells/wells.sql) |

**By what is worked out**

Each is a script of plain SELECT statements that a flow names. A geologist or an
engineer can read it, and change it, without knowing how a table is loaded.

| The question | File |
| --- | --- |
| Does the invoice agree with the order and the receipt? | [match_invoices](pipelines/purchasing/calc) |
| Which pump needs somebody to look at it? | [pump_health](pipelines/operations/calc) |
| Where is the well, and how near does it come to the next? | [well_path](pipelines/drilling/calc/well_path.sql), [closest_approach](pipelines/drilling/calc/closest_approach.sql) |
| How much of the rock is sand, and how porous is it? | [net_sand](pipelines/wells/calc/net_sand.sql) |
| How much oil is there? | [oil_in_place](pipelines/reservoir/calc/oil_in_place.sql) |
| Is the simulator right? | [forecast_check](pipelines/reservoir/calc/forecast_check.sql) |
| Does the seismic lie where the vessel was? | [line_check](pipelines/seismic/calc/line_check.sql) |
| Whose licence is the well in? | [well_licence](pipelines/licences/calc/well_licence.sql) |
| How strong is the clay? | [ground_strength](pipelines/ground/calc/ground_strength.sql) |

**By what can go wrong**

| Trouble | File |
| --- | --- |
| A value that does not read | [orders](pipelines/purchasing/orders.sql) holds the file, [alarms](pipelines/operations/alarms.sql) goes on without the value |
| A file that was cut | [equipment](pipelines/operations/equipment.sql), [sensor_readings](pipelines/operations/sensor_readings.sql), [supplier_invoices](pipelines/purchasing/supplier_invoices.sql) |
| A column that is new | [orders](pipelines/purchasing/orders.sql) follows it, [production_volumes](pipelines/operations/production_volumes.sql) stops for it |
| A column that changes its type | [vibration](pipelines/operations/vibration.sql) |
| An export that is too short | [suppliers](pipelines/purchasing/suppliers.sql) |
| A change that comes after a newer one | [hired_items](pipelines/operations/hired_items.sql) |
| A list that comes after a newer one | [spare_parts](pipelines/operations/spare_parts.sql) |
| A file that breaks a rule of the business | [well_logs](pipelines/wells/well_logs.sql), [ground](pipelines/ground/ground.sql) |
| A row that cannot be right | [work_permits](pipelines/operations/work_permits.sql) leaves it out and keeps it aside, and holds a file of another platform |
| A table that somebody emptied | It is filled again by the next run. [vibration](pipelines/operations/vibration.sql) and [verdict_log](pipelines/purchasing/verdict_log.sql) stay empty and take only what is new |
| Two files that are right by themselves and do not agree | [log_check](pipelines/wells/log_check.sql), [line_check](pipelines/seismic/line_check.sql) |
| Personal data that must not be loaded | [crew](pipelines/people/crew.sql), [health_certificates](pipelines/people/health_certificates.sql), [lab_results](pipelines/people/lab_results.sql), and whole rows in [trips](pipelines/people/trips.sql) |

**By what goes out**

| Receiver | File |
| --- | --- |
| The bank: a CSV file per month | [payments_to_bank](pipelines/deliver/payments_to_bank.sql) |
| The auditor: Parquet in zip archives | [purchases_to_auditor](pipelines/deliver/purchases_to_auditor.sql) |
| The authorities: a CSV file per week | [production_to_authorities](pipelines/deliver/production_to_authorities.sql) |
| CSV, only what changed since the file before | [hired_items_to_base](pipelines/deliver/hired_items_to_base.sql) |
| Parquet, only the new rows of a view | [alarms_to_maker](pipelines/deliver/alarms_to_maker.sql) |
| OSDU: log curves and their manifest | [logs_to_osdu](pipelines/deliver/logs_to_osdu.sql) |
| An archive of what came in | [archive_deliveries](pipelines/deliver/archive_deliveries.sql) |

**When a person has to step in**, see [runbook](runbook): see what ran and what failed, let in a held file, load
files again, build a table anew from the answers an API has given, take a file out,
hold a table to its source, write the checks that a table holds what its files hold,
try a load without writing, lay a table out another way, or start again from the
first day.

## What is in each folder

| Folder | What it holds |
| --- | --- |
| `pipelines` | One file per pipeline, by subject. A script in `calc` is a calculation a pipeline names |
| `runbook` | What a person runs when something is out of the ordinary |
| `checks` | Pipelines that hold the tables to the rows they must have |
| `rules` | Quality rules for well logs and ground investigations, and the well register they check against |
| `schemas` | The Protobuf schema of the platform's gateway |
| `setup` | Zones, schemas and the bank's API, run once |
| `deliveries` | What the partners and source systems deliver, a folder per day |
| `expected` | The rows each table must have, for each day |
| `tools` | The Python that writes `deliveries`, `expected` and `checks` |

`outbox`, `landing`, `sent` and `archive` appear when you run it. Git leaves them out.

## Start again

Empty the folder `outbox` and deliver 27 March again. Then run
[runbook/start_again.sql](runbook/start_again.sql) and the batch:

```
deltaforge-cli run runbook/start_again.sql
deltaforge-cli batch run nordhavet_daily --workspace <your workspace> --wait
```

The script drops every table with its files, which makes the flows forget what
they loaded, and says why deleting folders alone is not enough.

## Change it

The rows in `expected` are worked out by Python from the source files, by code that
has nothing to do with DeltaForge. That is what makes them worth comparing with.
Files of the oil industry are written and read with the libraries its own people
use, and where a pipeline has a formula, Python gets to the number another way.
When you change what a partner delivers, or a rule, write both anew:

```
pip install pyarrow fastavro numpy dliswriter dlisio segyio resfo pyshp shapely
cd tools
python make_deliveries.py
python expected.py
```

## Where the data comes from

People, companies, wells and numbers are made up, with one exception: the exchange
rates are real and come from Norges Bank, the central bank of Norway
(data.norges-bank.no). `tools/recorded` has a copy of its answer for these days.
