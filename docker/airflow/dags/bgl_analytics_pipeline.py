import json
import logging
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlsplit
from urllib.request import urlopen

from airflow import DAG
from airflow.sdk import get_current_context
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk.timezone import datetime


SOURCE_PATH = "hdfs://namenode:8020/data/bgl/parquet_v2"
ANALYTICS_OUTPUT_PATH = "hdfs://namenode:8020/data/bgl/analytics_full/level_counts"
SPARK_APPLICATION = "/opt/airflow/spark-apps/bgl-spark-processing.jar"
WEBHDFS_HOST = "http://namenode:9870"
LOGGER = logging.getLogger(__name__)


def _list_hdfs_path(path: str) -> list[dict[str, object]]:
    response_url = (
        f"{WEBHDFS_HOST}/webhdfs/v1{quote(path, safe='/')}"
        "?op=LISTSTATUS"
    )
    try:
        with urlopen(response_url, timeout=10) as response:
            payload = json.load(response)
    except (HTTPError, URLError, TimeoutError, json.JSONDecodeError) as error:
        raise RuntimeError(
            f"Unable to list HDFS path {path} through WebHDFS: {error}"
        ) from error

    statuses = payload.get("FileStatuses", {}).get("FileStatus", [])
    if not isinstance(statuses, list):
        raise RuntimeError(f"Unexpected WebHDFS response for {path}.")
    return statuses


def _find_non_empty_parquet_files(path: str) -> list[tuple[str, int]]:
    parquet_files: list[tuple[str, int]] = []
    for status in _list_hdfs_path(path):
        suffix = status.get("pathSuffix")
        entry_type = status.get("type")
        if not isinstance(suffix, str) or not isinstance(entry_type, str):
            raise RuntimeError(f"Invalid WebHDFS entry returned for {path}.")
        entry_path = f"{path.rstrip('/')}/{suffix}"
        if entry_type == "DIRECTORY":
            parquet_files.extend(_find_non_empty_parquet_files(entry_path))
        elif entry_type == "FILE" and suffix.endswith(".parquet"):
            length = status.get("length")
            if not isinstance(length, int):
                raise RuntimeError(f"Invalid file size returned for {entry_path}.")
            if length > 0:
                parquet_files.append((entry_path, length))
    return parquet_files


def validate_analytics_results() -> None:
    context = get_current_context()
    run_id = context["dag_run"].run_id
    output_path = urlsplit(ANALYTICS_OUTPUT_PATH)
    if output_path.scheme != "hdfs" or not output_path.path:
        raise RuntimeError(f"Unsupported HDFS output path: {ANALYTICS_OUTPUT_PATH}")

    LOGGER.info(
        "Validating Spark analytics output for run %s at %s",
        run_id,
        ANALYTICS_OUTPUT_PATH,
    )
    output_entries = _list_hdfs_path(output_path.path)
    success_entry = next(
        (
            entry
            for entry in output_entries
            if entry.get("pathSuffix") == "_SUCCESS"
            and entry.get("type") == "FILE"
        ),
        None,
    )
    if success_entry is None:
        raise RuntimeError(
            f"Missing Spark _SUCCESS marker in {ANALYTICS_OUTPUT_PATH}."
        )
    LOGGER.info("Validated Spark _SUCCESS marker in %s.", ANALYTICS_OUTPUT_PATH)

    parquet_files = _find_non_empty_parquet_files(output_path.path)
    if not parquet_files:
        raise RuntimeError(
            f"No non-empty Parquet files found below {ANALYTICS_OUTPUT_PATH}."
        )
    LOGGER.info(
        "HDFS analytics validation succeeded: found %d non-empty Parquet "
        "file(s) below %s.",
        len(parquet_files),
        ANALYTICS_OUTPUT_PATH,
    )
    for file_path, file_size in parquet_files:
        LOGGER.info("Validated Parquet file: %s (%d bytes)", file_path, file_size)


IMPALA_HOST = "bigdata-impalad"
IMPALA_PORT = 21050


def refresh_impala_tables() -> None:
    """Refresh Impala metadata for the streaming-fed tables."""
    from impala.dbapi import connect

    statements = [
        "REFRESH bgl.logs_full",
        "REFRESH bgl.logs_full_partitioned",
        "ALTER TABLE bgl.logs_full_partitioned RECOVER PARTITIONS",
        "REFRESH bgl.log_windows",
        "COMPUTE STATS bgl.log_windows",
    ]
    conn = connect(
        host=IMPALA_HOST,
        port=IMPALA_PORT,
        auth_mechanism="NOSASL",
        use_ssl=False,
    )
    try:
        with conn.cursor() as cursor:
            for statement in statements:
                LOGGER.info("Impala refresh: %s", statement)
                cursor.execute(statement)
    finally:
        conn.close()
    LOGGER.info("Impala refresh completed for streaming tables.")


with DAG(
    dag_id="bgl_analytics_pipeline",
    description="Run the BGL Spark analytics application.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bgl", "spark", "analytics"],
) as dag:
    check_hdfs_data = BashOperator(
        task_id="check_hdfs_data",
        bash_command=(
            "curl --fail --silent --show-error --max-time 10 "
            "'http://namenode:9870/webhdfs/v1/data/bgl/parquet_v2"
            "?op=GETFILESTATUS' >/dev/null"
        ),
    )

    run_spark_analytics = SparkSubmitOperator(
        task_id="run_spark_analytics",
        application=SPARK_APPLICATION,
        java_class="BGLAnalyticsDemo",
        application_args=[
            SOURCE_PATH,
            ANALYTICS_OUTPUT_PATH,
        ],
        conn_id="spark_default",
        deploy_mode="client",
        spark_binary="spark-submit",
        name="bgl-analytics-demo",
        driver_memory="768m",
        conf={
            "spark.driver.host": "airflow-scheduler",
            "spark.driver.bindAddress": "0.0.0.0",
            "spark.driver.port": "38040",
            "spark.blockManager.port": "38041",
            "spark.hadoop.fs.defaultFS": "hdfs://namenode:8020",
        },
        env_vars={
            "HADOOP_CONF_DIR": "/opt/airflow/hadoop-conf",
        },
    )

    validate_analytics = PythonOperator(
        task_id="validate_analytics",
        python_callable=validate_analytics_results,
    )

    refresh_impala = PythonOperator(
        task_id="refresh_impala",
        python_callable=refresh_impala_tables,
    )

    (
        check_hdfs_data
        >> run_spark_analytics
        >> validate_analytics
        >> refresh_impala
    )
