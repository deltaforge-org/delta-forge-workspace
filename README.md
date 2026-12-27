# DeltaForge Workspace

Pipelines to read, run and take from.

## Start here: `estate/`

[estate/](estate/README.md) is the data platform of a company made up for it, from
the files its partners deliver to the files it sends out. Every load is a `FLOW`:
CSV, Excel, XML, JSON, Parquet, Avro, ORC, Protobuf, EDIFACT, HL7, FHIR, an API,
tables, calculations and exports. What comes from under the ground is there too: well
logs, drilling surveys, seismic, depth maps, reservoir forecasts, licence maps and
ground investigations. It shows every type of flow and every setting a flow has, each
where a real company would need it.

It comes with four days of deliveries, in which files arrive late, twice, cut short
and with new columns, and with the rows every table must have at the end of each day.

```
git clone https://github.com/deltaforge-org/delta-forge-workspace.git
code delta-forge-workspace/estate
```

## The industry projects: `local/` and `cloud/`

Fourteen smaller projects, one per industry. They are written with `CREATE TABLE`,
`INSERT` and `MERGE` instead of flows, and bring their data along as SQL, except
`wwi-datalake`, which reads the WideWorldImporters database on a SQL Server.

| Project | Zone | Worth a look for |
| --- | --- | --- |
| banking-transactions | `bank` | Fraud scores, customers with history (SCD2), time travel |
| cybersecurity-incidents | `cyber` | Three alert sources in one table, bloom filters |
| ecommerce-orders | `ecom` | Orders from three channels merged, customer segments |
| government-tax-filing | `tax` | Amendments that leave the original filing as it was |
| healthcare-patient-ehr | `ehr` | Pseudonymised patients, erasing a person, RESTORE |
| hr-workforce | `hr` | Employee history, pay analysis, masked columns |
| insurance-claims | `ins` | Policies as they were on the day of a claim |
| legal-case-management | `legal` | Graph queries with Cypher beside a star schema |
| logistics-shipments | `logi` | Events that may come twice, counted once |
| manufacturing-iot | `mfg` | Sensor anomalies, CHECK constraints |
| real-estate-property | `realty` | Assessments over the years, and a correction |
| supply-chain-analytics | `sc` | One pipeline made of many scripts (`INCLUDE SCRIPT`) |
| telecom-cdr | `telco` | A source whose layout changes three times |
| wwi-datalake | `wwi_lake` | A whole warehouse from a SQL Server database |

The files of a project are numbered, and run in that order. In
`supply-chain-analytics` they are in folders, and `pipeline.sql` names them in order.

The two folders hold the same projects:

- **`local/`** is for DeltaForge on your own computer or server. The tables go where
  its storage is.
- **`cloud/`** is for a cloud deployment. Each zone names a storage connection, so the
  tables go to the lake. See [cloud/README.md](cloud/README.md).

## Add it to DeltaForge

In the app, open **Workspaces**, add this repository (or a fork of your own), and
choose **Scan**. It lists the files it finds, and you choose which to import. Take
`estate`, or `local`, or `cloud`: the last two make the same pipelines and zones, so
never both.
