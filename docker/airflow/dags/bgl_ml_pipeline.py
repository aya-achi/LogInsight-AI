"""DAG ML — phase 1 : detection d'anomalies IsolationForest.

Taches : extract_features -> train_score_iforest -> refresh_impala.
Declenchement manuel uniquement (schedule=None).
Le script ml/anomaly/train_iforest.py est monte dans le conteneur
scheduler via /opt/airflow/ml (voir docker/airflow/docker-compose.yml).
"""

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk.timezone import datetime

ML_SCRIPT = "/opt/airflow/ml/anomaly/train_iforest.py"
ML_ENV = {
    "IMPALA_HOST": "bigdata-impalad",
    "IMPALA_PORT": "21050",
    "WEBHDFS_URL": "http://namenode:9870",
}

with DAG(
    dag_id="bgl_ml_pipeline",
    description="IsolationForest anomaly detection on bgl.log_windows.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["bgl", "ml", "anomaly"],
) as dag:
    extract_features = BashOperator(
        task_id="extract_features",
        bash_command=f"python {ML_SCRIPT} extract",
        env=ML_ENV,
    )

    train_score_iforest = BashOperator(
        task_id="train_score_iforest",
        bash_command=f"python {ML_SCRIPT} train",
        env=ML_ENV,
    )

    refresh_impala = BashOperator(
        task_id="refresh_impala",
        bash_command=f"python {ML_SCRIPT} refresh",
        env=ML_ENV,
    )

    extract_features >> train_score_iforest >> refresh_impala
