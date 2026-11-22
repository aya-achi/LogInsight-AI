"""DAG ML — detection d'anomalies + clustering de templates.

Taches :
  extract_features -> train_score_iforest -> refresh_impala
  build_templates  -> cluster_templates -> refresh_templates

Declenchement manuel uniquement (schedule=None).
Les scripts ml/ sont montes dans le conteneur scheduler via
/opt/airflow/ml (voir docker/airflow/docker-compose.yml).
"""

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk.timezone import datetime

ML_ENV = {
    "IMPALA_HOST": "bigdata-impalad",
    "IMPALA_PORT": "21050",
    "WEBHDFS_URL": "http://namenode:9870",
    "WEBHDFS_DATANODE_HOST": "datanode:9864",
    "PARQUET_DIR": "/tmp/bgl_pq_v2",
}

with DAG(
    dag_id="bgl_ml_pipeline",
    description="Anomaly detection + template clustering on BGL logs.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bgl", "ml", "anomaly", "templates"],
) as dag:
    extract_features = BashOperator(
        task_id="extract_features",
        bash_command="python /opt/airflow/ml/anomaly/train_iforest.py extract",
        env=ML_ENV,
    )

    train_score_iforest = BashOperator(
        task_id="train_score_iforest",
        bash_command="python /opt/airflow/ml/anomaly/train_iforest.py train",
        env=ML_ENV,
    )

    refresh_impala = BashOperator(
        task_id="refresh_impala",
        bash_command="python /opt/airflow/ml/anomaly/train_iforest.py refresh",
        env=ML_ENV,
    )

    build_templates = BashOperator(
        task_id="build_templates",
        bash_command=(
            "python /opt/airflow/ml/templates/drain_templates.py "
            "all --source hdfs"
        ),
        env=ML_ENV,
    )

    cluster_templates = BashOperator(
        task_id="cluster_templates",
        bash_command=(
            "python /opt/airflow/ml/clustering/cluster_templates.py all"
        ),
        env=ML_ENV,
    )

    refresh_templates = BashOperator(
        task_id="refresh_templates",
        bash_command=(
            "python /opt/airflow/ml/templates/drain_templates.py refresh"
        ),
        env=ML_ENV,
    )

    build_minute_templates = BashOperator(
        task_id="build_minute_templates",
        bash_command=(
            "python /opt/airflow/ml/templates/minute_templates.py"
        ),
        env=ML_ENV,
    )

    extract_features >> train_score_iforest >> refresh_impala
    build_templates >> cluster_templates >> refresh_templates
    build_templates >> build_minute_templates
