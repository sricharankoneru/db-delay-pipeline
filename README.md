# German Rail Delay Pipeline

An automated AWS data pipeline that collects live delay data for Deutsche Bahn trains at the 16 German state-capital main stations every 10 minutes, stores it in a partitioned S3 data lake, and analyses punctuality in Tableau.

![Dashboard: where are trains late?](docs/dashboard_where.png)

## Highlights

- **65 days of continuous collection** (7 Oct – 10 Dec 2026), **8,939 automated ingestion runs** (~96% of scheduled 10-minute runs)
- **5.8 million raw snapshots** deduplicated into **342,027 observations**
- Fully serverless: Lambda, EventBridge, S3, Glue, Step Functions, Athena, CloudWatch, SNS
- Self-maintaining: the timetable refreshes daily, new partitions are registered automatically, and failures trigger email alerts

## Architecture

![Architecture](docs/architecture.png)

| Stage | Service | What it does |
|---|---|---|
| Ingestion | **Lambda** `db-delay-ingestion` (EventBridge, every 10 min) | Pulls the GTFS-RT live feed, keeps DB rail trips (route_type 2) at the 16 target stations, writes a CSV to `raw/year=/month=/day=` |
| Timetable refresh | **Lambda** `db-gtfs-refresh` (daily) | Downloads the GTFS static timetable to `gtfs_static/` and updates a `current.json` pointer last, so ingestion never reads a half-written timetable |
| Daily ETL | **Step Functions** (EventBridge Scheduler) | Runs the Glue Crawler, then the Glue job |
| Catalog | **Glue Crawler** | Registers new day partitions in the `raw` table |
| Transform | **Glue PySpark job** | Deduplicates snapshots (latest reading per trip, stop and day), fixes column types, writes partitioned Parquet to `curated/` |
| Query | **Athena** | SQL on `curated`; partition projection finds new days without a crawler |
| Visualise | **Tableau** | Two dashboards and a story (where, when, how, findings) |
| Monitoring | **CloudWatch + SNS** | Custom metrics and alarms with email alerts |

## Engineering decisions

- **Daily timetable refresh keeps trip IDs in sync.** The live feed only contains IDs; station names come from the static timetable. When the timetable is out of date, IDs point to the wrong trips. A separate Lambda refreshes it daily, and a `StaticAgeHours` alarm fires if the timetable is older than 30 hours.
- **Idempotent ETL.** The Glue job uses dynamic partition overwrite, so re-running it replaces day folders instead of appending duplicates. Running it twice gives the same result as running it once.
- **Schema drift handling.** Trip and stop IDs in the feed changed from numeric to alphanumeric values. The Glue job casts both to `string` (`resolveChoice`), so mixed types never produce nested Parquet columns.
- **Partition projection on `curated`.** Athena calculates partition locations from the `year/month/day` pattern, so the curated table needs no crawler or `MSCK REPAIR`.
- **Monitoring that has caught real failures.** Alarms on Lambda errors, failed Step Functions executions and timetable age send emails via SNS. Custom metrics (`MatchedRows`, `DBTripsMatched`, `LiveTrips`, `StaticAgeHours`) are emitted with the CloudWatch embedded metric format.
- **Cost-aware design.** Serverless services only, an S3 lifecycle rule expires old timetable copies after 14 days, and a budget alert is configured.

## Findings

![Dashboard: when are trains late?](docs/dashboard_when.png)

- **About 1 in 4 arrivals is late:** 26.2% arrive 5+ minutes late; the average delay is 4.6 minutes.
- **Location matters most:** Hannover (38.6%) and Bremen (36.7%) have the highest share of late arrivals, Saarbrücken (12.4%) and Potsdam (12.8%) the lowest.
- **Weekdays are worse than weekends:** about 28% late on weekdays vs. about 17–19% on Saturdays and Sundays.
- **Most delays are moderate:** about half of all arrivals are within 1 minute of schedule; about 8% are 15+ minutes late.

## Repository structure

| File | Purpose |
|---|---|
| `lambda_function.py` | Ingestion Lambda (live feed → S3 raw) |
| `gtfs_refresh_lambda.py` | Daily timetable refresh Lambda |
| `glue_etl_db_delay_transform.py` | Glue PySpark job (raw → curated) |
| `step_functions_state_machine.json` | Step Functions definition (crawler → Glue job) |
| `athena_ddl_raw.sql`, `athena_ddl_curated.sql` | Athena table definitions |
| `diagnostics/` | Read-only local scripts used to check data quality |
| `docs/` | Architecture diagram and dashboard screenshots |

## Data notes

- **Scope:** one main station (Hbf) per federal state, chosen as the state's representative; results describe these stations, not whole states. Only DB rail services are included; other operators at the same stations are not.
- **Period:** analysis starts on 7 Oct 2026, after the daily timetable refresh was in place. Earlier data was collected with an outdated timetable and is excluded.
- **Delay values:** stops without a reported arrival delay are recorded as 0 min, which may slightly overstate punctuality. Negative values are early arrivals.
- **Coverage:** weekend days have fewer observations than weekdays; the reason has not been determined. Kiel has very few observations (218).
- **Time zones:** S3 day folders use UTC dates; the dashboards show local time (Berlin).

## Possible next steps

- Infrastructure as code (Terraform); the current setup was built in the AWS console
- Least-privilege IAM policies for all roles
- Train category (ICE / IC / RE / RB / S-Bahn) as an extra dimension

## Data source

Timetable and real-time data from [gtfs.de](https://gtfs.de) (GTFS static and GTFS-RT feeds).
