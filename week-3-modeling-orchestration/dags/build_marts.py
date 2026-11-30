import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import dag
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig, RenderConfig
from cosmos.constants import LoadMode, TestBehavior

from dags_support.assets import FX_RATES, MARTS, SILVER

DBT_PROJECT = Path(os.environ.get("ECOM_DBT_PROJECT_DIR", "/opt/dbt/ecom"))
DBT_TARGET = "athena" if os.environ.get("ECOM_ENV") == "aws" else "local"


@dag(
    schedule=SILVER | FX_RATES,
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["dbt", "marts"],
    doc_md="Runs when silver or FX data changes: dbt seed, snapshot and build with tests after each model.",
)
def dbt_marts():
    models = DbtTaskGroup(
        group_id="ecom",
        project_config=ProjectConfig(DBT_PROJECT, install_dbt_deps=True),
        profile_config=ProfileConfig(
            profile_name="ecom",
            target_name=DBT_TARGET,
            profiles_yml_filepath=DBT_PROJECT / "profiles.yml",
        ),
        execution_config=ExecutionConfig(dbt_executable_path=os.environ.get("ECOM_DBT_EXECUTABLE", "dbt")),
        render_config=RenderConfig(
            load_method=LoadMode.DBT_LS,
            test_behavior=TestBehavior.AFTER_EACH,
            exclude=["path:models/redshift"],
        ),
        operator_args={"install_deps": True},
    )
    models >> EmptyOperator(task_id="publish_marts", outlets=[MARTS])


dbt_marts()
