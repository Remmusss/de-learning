import os
from collections.abc import Sequence

from airflow.models import BaseOperator
from airflow.sdk import Asset

ENV = os.environ.get("ECOM_ENV", "local")
SPARK_POOL = "spark"


def run_pipeline_job(job: str, *args: str) -> None:
    from pipelines.run import main

    main([job, *args])


def emr_submit_parameters() -> str:
    artifacts = os.environ["ECOM_ARTIFACTS_URI"]
    conf = {
        "spark.jars": "/usr/share/aws/iceberg/lib/iceberg-spark3-runtime.jar",
        "spark.submit.pyFiles": f"{artifacts}/pipelines.zip",
        "spark.emr-serverless.driverEnv.ECOM_ENV": "aws",
        "spark.executorEnv.ECOM_ENV": "aws",
    }
    for key in ("ECOM_WAREHOUSE", "ECOM_LANDING_URI", "ECOM_CHECKPOINT_ROOT", "ECOM_PROJECT", "ECOM_AWS_REGION"):
        conf[f"spark.emr-serverless.driverEnv.{key}"] = os.environ[key]
    return " ".join(f"--conf {k}={v}" for k, v in conf.items())


def spark_job(
    task_id: str,
    job: str,
    args: Sequence[str] = (),
    outlets: Sequence[Asset] = (),
) -> BaseOperator:
    if ENV == "aws":
        from airflow.providers.amazon.aws.operators.emr import EmrServerlessStartJobOperator

        return EmrServerlessStartJobOperator(
            task_id=task_id,
            application_id=os.environ["ECOM_EMR_APPLICATION_ID"],
            execution_role_arn=os.environ["ECOM_EMR_JOB_ROLE_ARN"],
            job_driver={
                "sparkSubmit": {
                    "entryPoint": f"{os.environ['ECOM_ARTIFACTS_URI']}/run.py",
                    "entryPointArguments": [job, *args],
                    "sparkSubmitParameters": emr_submit_parameters(),
                }
            },
            configuration_overrides={
                "monitoringConfiguration": {
                    "s3MonitoringConfiguration": {"logUri": f"{os.environ['ECOM_ARTIFACTS_URI']}/logs/"}
                }
            },
            name=f"{job}-{{{{ ts_nodash }}}}",
            deferrable=True,
            outlets=list(outlets),
        )

    from airflow.providers.standard.operators.python import PythonOperator

    return PythonOperator(
        task_id=task_id,
        python_callable=run_pipeline_job,
        op_args=[job, *args],
        pool=SPARK_POOL,
        outlets=list(outlets),
    )
