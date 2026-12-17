from datetime import datetime, timezone

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator


SPARK_SUBMIT = (
    "/opt/spark/bin/spark-submit "
    "--master spark://spark-master:7077 "
    "--deploy-mode client "
    "--conf spark.driver.host=airflow "
    "--conf spark.driver.bindAddress=0.0.0.0 "
    "--conf spark.executor.memory=1g "
    "--conf spark.cores.max=2 "
)

with DAG(
    dag_id="us_accidents_analytics",
    description="US Accidents Analytics Pipeline",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["spark", "hdfs", "postgresql"]
) as dag:

    check_curated = BashOperator(
        task_id="check_curated",
        bash_command=SPARK_SUBMIT +
        "/opt/spark/work/validation/check_curated.py"
    )

    build_state = BashOperator(
        task_id="build_state_analytics",
        bash_command="ANALYTICS_STAGE=1 " + SPARK_SUBMIT +
        "/opt/spark/work/analytics/build_state_analytics.py"
    )

    build_weather = BashOperator(
        task_id="build_weather_analytics",
        bash_command="ANALYTICS_STAGE=1 " + SPARK_SUBMIT +
        "/opt/spark/work/analytics/build_weather_analytics.py"
    )

    build_time = BashOperator(
        task_id="build_time_analytics",
        bash_command="ANALYTICS_STAGE=1 " + SPARK_SUBMIT +
        "/opt/spark/work/analytics/build_time_analytics.py"
    )

    validate_and_publish = BashOperator(
        task_id="validate_and_publish",
        bash_command="python3 /opt/spark/work/analytics/validate_and_publish.py"
    )

    check_curated >> build_state >> build_weather >> build_time >> validate_and_publish