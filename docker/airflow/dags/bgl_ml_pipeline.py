"""DAG ML — detection d'anomalies + templates, clusters et familles.

Taches (executees une par une, max_active_tasks=1, pour rester dans la
limite memoire du scheduler) :
  extract_features -> train_score_iforest -> refresh_impala
  build_templates -> cluster_templates -> build_families
                  -> name_families -> refresh_templates
  build_templates -> build_minute_templates

Les familles sont figees : build_families applique l'affectation
cluster -> famille de ml/clustering/family_assignment.csv (le KMeans des
familles varie selon les versions de scikit-learn/numpy) et name_families
reprend les noms de ml/clustering/families_metrics.json (aucun appel LLM).
La table bgl.template_clusters reste ainsi identique d'un run a l'autre.

Les scripts ml/ sont montes en lecture seule dans le scheduler
(/opt/airflow/ml) ; les metrics.json produits par le DAG sont ecrits dans
ML_METRICS_DIR (dans le conteneur), le depot n'est pas modifie.

Declenchement manuel uniquement (schedule=None).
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
    "ML_METRICS_DIR": "/tmp/bgl_ml_metrics",
}

ML = "/opt/airflow/ml"


def task(task_id, cmd):
    return BashOperator(
        task_id=task_id,
        bash_command=f"python {ML}/{cmd}",
        env=ML_ENV,
        append_env=True,
    )


with DAG(
    dag_id="bgl_ml_pipeline",
    description="Anomaly detection + template clustering on BGL logs.",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    max_active_tasks=1,
    tags=["bgl", "ml", "anomaly", "templates"],
) as dag:
    extract_features = task(
        "extract_features", "anomaly/train_iforest.py extract")
    train_score_iforest = task(
        "train_score_iforest", "anomaly/train_iforest.py train")
    refresh_impala = task(
        "refresh_impala", "anomaly/train_iforest.py refresh")

    build_templates = task(
        "build_templates", "templates/drain_templates.py all --source hdfs")
    cluster_templates = task(
        "cluster_templates", "clustering/cluster_templates.py all")
    build_families = task(
        "build_families", "clustering/families.py --frozen")
    name_families = task(
        "name_families", "clustering/name_families.py reuse")
    refresh_templates = task(
        "refresh_templates", "templates/drain_templates.py refresh")
    build_minute_templates = task(
        "build_minute_templates", "templates/minute_templates.py")

    extract_features >> train_score_iforest >> refresh_impala
    (build_templates >> cluster_templates >> build_families
     >> name_families >> refresh_templates)
    build_templates >> build_minute_templates
