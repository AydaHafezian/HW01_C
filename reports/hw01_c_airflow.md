# HW01-C — Airflow Scheduled Pipeline

## DAG ID

`qbc12_hw01_ayda_hafezian_airbnb_pipeline`

## Airflow URL

http://185.50.38.163:33013/home

## Successful Run Timestamp

2026-05-31 14:30 UTC

## Refreshed Object

`student_ayda_hafezian.mv_airbnb_neighbourhood_summary`

## Validation Result

The Airflow DAG completed successfully and the validation task passed.

Required validation checks:

- `row_count > 0`: passed
- `null_neighbourhoods == 0`: passed
- `bad_prices == 0`: passed
- `bad_availability == 0`: passed

## DAG Workflow

read_config -> refresh_summary -> validate_summary -> choose_report_path -> write_success_report / write_failure_report

## Screenshot Paths

- `screenshots/airflow_dag_graph.png`
- `screenshots/airflow_success_run.png`

## Notes

Database credentials were read from Airflow Variables.
The full Airbnb dataset was not moved into Python.
The materialized view was created/refreshed directly inside PostgreSQL.
