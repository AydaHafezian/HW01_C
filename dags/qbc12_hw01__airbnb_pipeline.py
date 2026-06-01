
from __future__ import annotations

import json
import os
from datetime import datetime

import psycopg2
from airflow.decorators import dag, task
from airflow.models import Variable


DAG_ID = "qbc12_hw01__airbnb_pipeline"
STUDENT_SCHEMA = "student_"
MV_NAME = "mv_airbnb_neighbourhood_summary"

SOURCE_SCHEMA = "public"
SOURCE_TABLE = "airbnb_listings"

REPORT_DIR = "/opt/airflow/dags/reports"


def make_engine(config: dict):
    """
    Create a PostgreSQL connection using Airflow Variables.
    The assignment asks for make_engine(); here it returns a psycopg2 connection.
    """
    return psycopg2.connect(
        host=config["host"],
        port=int(config["port"]),
        dbname=config["dbname"],
        user=config["user"],
        password=config["password"],
    )


@dag(
    dag_id=DAG_ID,
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["hw01", "airflow", "airbnb", "qbc12"],
)
def qbc12_hw01_airbnb_pipeline():

    @task(task_id="read_config")
    def read_config():
        """
        Read database credentials from Airflow Variables.
        """
        return {
            "host": Variable.get("QBC12_DB_HOST"),
            "port": Variable.get("QBC12_DB_PORT"),
            "dbname": Variable.get("QBC12_DB_NAME"),
            "user": Variable.get("QBC12_DB_USER"),
            "password": Variable.get("QBC12_DB_PASSWORD"),
        }


    @task(task_id="refresh_summary")
    def refresh_summary(config: dict):
        """
        Create schema, create/refresh the materialized view, and create indexes.
        This runs inside Postgres and does not move the full dataset into Python.
        """
        create_schema_sql = f"""
        CREATE SCHEMA IF NOT EXISTS {STUDENT_SCHEMA};
        """

        create_mv_sql = f"""
        CREATE MATERIALIZED VIEW IF NOT EXISTS {STUDENT_SCHEMA}.{MV_NAME} AS
        SELECT
            neighbourhood_group,
            neighbourhood,
            COUNT(*) AS listing_count,
            ROUND(AVG(price::numeric), 2) AS avg_price,
            ROUND(AVG(availability_365::numeric), 2) AS avg_availability,
            ROUND(AVG(number_of_reviews::numeric), 2) AS avg_reviews
        FROM {SOURCE_SCHEMA}.{SOURCE_TABLE}
        GROUP BY neighbourhood_group, neighbourhood;
        """

        create_index_group_sql = f"""
        CREATE INDEX IF NOT EXISTS idx_{MV_NAME}_group
        ON {STUDENT_SCHEMA}.{MV_NAME} (neighbourhood_group);
        """

        create_index_neighbourhood_sql = f"""
        CREATE INDEX IF NOT EXISTS idx_{MV_NAME}_neighbourhood
        ON {STUDENT_SCHEMA}.{MV_NAME} (neighbourhood);
        """

        refresh_mv_sql = f"""
        REFRESH MATERIALIZED VIEW {STUDENT_SCHEMA}.{MV_NAME};
        """

        with make_engine(config) as conn:
            with conn.cursor() as cur:
                cur.execute(create_schema_sql)
                cur.execute(create_mv_sql)
                cur.execute(create_index_group_sql)
                cur.execute(create_index_neighbourhood_sql)
                cur.execute(refresh_mv_sql)
            conn.commit()

        return {
            "schema": STUDENT_SCHEMA,
            "materialized_view": f"{STUDENT_SCHEMA}.{MV_NAME}",
            "refreshed": True,
            "refreshed_at": datetime.utcnow().isoformat(),
        }


    @task(task_id="validate_summary")
    def validate_summary(config: dict):
        """
        Required checks:
        - row_count > 0
        - null_neighbourhoods == 0
        - bad_prices == 0
        - bad_availability == 0
        """
        with make_engine(config) as conn:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {STUDENT_SCHEMA}.{MV_NAME};")
                row_count = cur.fetchone()[0]

                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {STUDENT_SCHEMA}.{MV_NAME}
                    WHERE neighbourhood IS NULL;
                    """
                )
                null_neighbourhoods = cur.fetchone()[0]

                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {STUDENT_SCHEMA}.{MV_NAME}
                    WHERE avg_price IS NULL
                       OR avg_price < 0
                       OR avg_price > 10000;
                    """
                )
                bad_prices = cur.fetchone()[0]

                cur.execute(
                    f"""
                    SELECT COUNT(*)
                    FROM {STUDENT_SCHEMA}.{MV_NAME}
                    WHERE avg_availability IS NULL
                       OR avg_availability < 0
                       OR avg_availability > 365;
                    """
                )
                bad_availability = cur.fetchone()[0]

        passed = (
            row_count > 0
            and null_neighbourhoods == 0
            and bad_prices == 0
            and bad_availability == 0
        )

        return {
            "row_count": row_count,
            "null_neighbourhoods": null_neighbourhoods,
            "bad_prices": bad_prices,
            "bad_availability": bad_availability,
            "passed": passed,
            "validated_at": datetime.utcnow().isoformat(),
            "materialized_view": f"{STUDENT_SCHEMA}.{MV_NAME}",
        }


    @task.branch(task_id="choose_report_path")
    def choose_report_path(validation_result: dict):
        """
        Choose success or failure report path based on validation result.
        """
        if validation_result["passed"]:
            return "write_success_report"
        return "write_failure_report"


    @task(task_id="write_success_report")
    def write_success_report(validation_result: dict):
        """
        Write a success report.
        """
        os.makedirs(REPORT_DIR, exist_ok=True)

        report = {
            "status": "success",
            "dag_id": DAG_ID,
            "run_timestamp": datetime.utcnow().isoformat(),
            **validation_result,
        }

        report_path = os.path.join(REPORT_DIR, "hw01_c_airflow_success.json")

        with open(report_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

        return report_path


    @task(task_id="write_failure_report")
    def write_failure_report(validation_result: dict):
        """
        Write a failure report, then fail the task as required.
        """
        os.makedirs(REPORT_DIR, exist_ok=True)

        report = {
            "status": "failure",
            "dag_id": DAG_ID,
            "run_timestamp": datetime.utcnow().isoformat(),
            **validation_result,
        }

        report_path = os.path.join(REPORT_DIR, "hw01_c_airflow_failure.json")

        with open(report_path, "w", encoding="utf-8") as f:
            json.dump(report, f, indent=2, ensure_ascii=False)

        raise ValueError(
            f"Validation failed for {validation_result['materialized_view']}. "
            f"Failure report written to {report_path}"
        )


    config = read_config()
    refresh_result = refresh_summary(config)
    validation_result = validate_summary(config)
    branch_result = choose_report_path(validation_result)

    success_report = write_success_report(validation_result)
    failure_report = write_failure_report(validation_result)

    config >> refresh_result >> validation_result >> branch_result
    branch_result >> [success_report, failure_report]


dag = qbc12_hw01_airbnb_pipeline()
