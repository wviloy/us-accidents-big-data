"""Airflow DAG; ETL stages are idempotent and replace derived layers."""
from datetime import datetime, timedelta
import os
from airflow import DAG
from airflow.operators.bash import BashOperator

ROOT=os.environ.get("PROJECT_ROOT","/opt/project")
PYTHON=os.environ.get("PROJECT_PYTHON","python")
DEFAULT_ARGS={"owner":"student-project","retries":2,"retry_delay":timedelta(minutes=5)}

with DAG(dag_id="us_accidents_big_data", start_date=datetime(2026,1,1), schedule=None,
         catchup=False, default_args=DEFAULT_ARGS, description="Spark ETL, hypothesis analysis, ML and PostgreSQL marts") as dag:
    source_check=BashOperator(task_id="check_source",bash_command=f"cd {ROOT} && PROJECT_ROOT={ROOT} {PYTHON} src/pipeline.py validate")
    silver=BashOperator(task_id="build_silver",bash_command=f"cd {ROOT} && PROJECT_ROOT={ROOT} {PYTHON} src/pipeline.py build-silver")
    marts=BashOperator(task_id="build_gold_marts",bash_command=f"cd {ROOT} && PROJECT_ROOT={ROOT} {PYTHON} src/pipeline.py build-marts")
    hypotheses=BashOperator(task_id="test_hypotheses",bash_command=f"cd {ROOT} && PROJECT_ROOT={ROOT} {PYTHON} src/pipeline.py hypotheses")
    ml=BashOperator(task_id="fit_kmeans",bash_command=f"cd {ROOT} && PROJECT_ROOT={ROOT} {PYTHON} src/pipeline.py ml")
    load=BashOperator(task_id="load_postgres",bash_command=f"cd {ROOT} && PROJECT_ROOT={ROOT} {PYTHON} src/load_postgres.py")
    source_check >> silver >> marts >> hypotheses >> ml >> load
