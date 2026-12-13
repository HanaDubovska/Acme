# ACME-Flying ETL (DW project, Block 2)

Apache Airflow 3 + Polars pipeline that extracts AIMS, AMOS and the external CSV
files, cleans them against business rules BR1-BR18, and loads the two star schemas
of `ACME_Flying_DW.sql` in Oracle (`fact_aircraft_operation`, `fact_logbook_report`
and their conformed dimensions).

## Project structure

```
dags/
  acme_etl_dag.py         control flow: the ETL DAG (orchestration only)
  acme_profiling_dag.py   read-only profiling of the sources (rule violation counts)
  acme_00_test_connections.py  checks connectivity to every source and target
  acme_lib/               data flow, reusable and Airflow-independent
    config.py             paths, connection ids, thresholds, source files
    sources.py            extraction SQL and CSV readers
    transform.py          cleaning rules, derived measures, dimensions, facts (pure)
    storage.py            Parquet checkpoints and rejected-record files
    warehouse.py          transactional Oracle load and reconciliation
  .airflowignore          keeps acme_lib out of DAG parsing
data_sources/             the 4 external CSV files
tests/
  test_transform.py       unit tests of every rule (no Airflow, no database)
  fake_run.py             end-to-end run with synthetic data and a fake Oracle
                          that enforces the PK/FK/CHECK constraints of the DW
sample_output/            QUALITY_REPORT.md of the delivered run
requirements.txt
```

## Setup

```bash
uv venv --python 3.11 .venv && source .venv/bin/activate
uv pip install -r requirements.txt \
  --constraint https://raw.githubusercontent.com/apache/airflow/constraints-3.3.2/constraints-3.11.txt
export AIRFLOW_HOME="$PWD/airflow" AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export SOURCE_DATA_PATH="$PWD/data_sources" STAGING_AREA_PATH="$PWD/staging_area" REJECTED_PATH="$PWD/rejected"
mkdir -p staging_area rejected
airflow standalone
```

Airflow connections (Admin > Connections), UPC VPN required:

| Id | Type | Host | Port | Database / Schema | Extra |
|---|---|---|---|---|---|
| AIMS | Postgres | postgresfib17.fib.upc.edu | 5432 | AIMS | |
| AMOS | Postgres | postgresfib17.fib.upc.edu | 5432 | AMOS | |
| ORABD | Oracle | oraclefib.fib.upc.edu | 1521 | schema = UPC user | `{"service_name": "orabd"}` |

The DW tables must exist (run `ACME_Flying_DW.sql` once). Then trigger `acme_etl`.

## What a run produces

* `staging_area/<run_id>/*.parquet` - checkpoint of every task (raw, clean, derived, dims, facts).
* `rejected/<run_id>/<source>__rejected.csv` - removed rows with `dq_rule` and `dq_reason`.
* `rejected/<run_id>/<source>__flagged.csv` - kept rows that break a rule on a column the DW does not use.
* `rejected/<run_id>/<source>__out_of_scope.csv` - valid rows not needed (other period / kind).
* `rejected/<run_id>/QUALITY_REPORT.md` and `quality_report.json` - counts per rule.
* Oracle: all DW tables refreshed in a single transaction, then reconciled.

## Data lineage

| DW column | Source | Rule |
|---|---|---|
| fh | AIMS.Flights | actualArrival - actualDeparture (hours), not cancelled |
| takeoffs | AIMS.Flights | 1 per non-cancelled flight |
| cn | AIMS.Flights | cancelled = true |
| dy, delay_minutes | AIMS.Flights | delay code present and 15 < actualDeparture - scheduledDeparture < 360 min |
| adoss | AMOS.MaintenanceEvents | kinds Maintenance, Revision; merged intervals, split per day |
| adosu | AMOS.MaintenanceEvents | kind AircraftOnGround, minus time already in scheduled maintenance |
| adis | derived | 1 - adoss - adosu for every aircraft and day |
| day_date | AIMS / AMOS | date(scheduledDeparture) (BR15), maintenance split at midnight, reportingDate |
| report_count | AMOS.TechnicalLogBookOrders | entries per aircraft, day, reporter |
| model, manufacturer, serial | lookup CSV | corrected / completed by the manufacturer master files |
| reporter airport | personnel CSV | MAREP only; pilots and unknown staff = 'UNK' |
| (validation only) | AMOS.OperationInterruption | checked against AIMS by flightID (BR3, BR8, BR9) |

## Tests

```bash
python -m pytest tests/test_transform.py -q     # rules, measures, dimensions
python tests/fake_run.py                         # whole DAG with a fake Oracle
```
