from datetime import timedelta

import pendulum
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

with DAG(
    dag_id="titanic_etl",
    start_date=pendulum.datetime(2026, 1, 1, tz="Asia/Kolkata"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30),
                  "execution_timeout": timedelta(minutes=10)},
    tags=["titanic", "pyspark"],
) as dag:
    def stage(name):
        return BashOperator(
            task_id=name,
            bash_command=f"python /opt/airflow/src/titanic/pipeline.py {name}",
            env={"DAG_RUN_ID": "{{ run_id }}", "SPARK_LOCAL_IP": "127.0.0.1"},
            append_env=True,
            do_xcom_push=False,
        )

    stage("extract") >> stage("clean") >> stage("validate") >> stage("report")
