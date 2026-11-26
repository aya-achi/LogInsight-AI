#!/usr/bin/env python3
"""Niveau « famille » au-dessus des clusters de templates (module 2).

Regroupe les clusters KMeans (bgl.template_clusters) en familles :
TF-IDF sur les templates, vecteur moyen par cluster, KMeans k=15..25
choisi par silhouette (sur les centroïdes de clusters).

Sortie : parquet /data/bgl/ml/template_clusters/clusters.parquet
         ecrase avec colonnes family_id + family_label (3-4 top termes)
         + table bgl.template_clusters recreee
         + ml/clustering/families_metrics.json

Modes :
  (defaut)  : KMeans k=15..25 sur les centroides de clusters.
  --frozen  : applique l'affectation cluster -> famille figee dans
              ml/clustering/family_assignment.csv (utilise par le DAG).
              Le KMeans des familles (silhouette ~0,07) n'est pas stable
              d'une version de scikit-learn/numpy a l'autre ; figer
              l'affectation garde les familles nommees coherentes.
              Libelles, statistiques et silhouette sont recalcules.
Env   : IMPALA_HOST, IMPALA_PORT, WEBHDFS_URL, WEBHDFS_DATANODE_HOST,
        ML_METRICS_DIR
"""

import json
import os
import sys
import tempfile
import time

import numpy as np
import pandas as pd

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "anomaly")
)
from train_iforest import (  # noqa: E402
    impala_connect,
    metrics_path,
    webhdfs_write_file,
)

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "templates")
)
from drain_templates import webhdfs_download  # noqa: E402

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)))
)
from cluster_templates import (  # noqa: E402
    HDFS_CLUSTERS_DIR,
    LOCAL_CLUSTERS,
    TEMPLATES_TABLE,
    fetch_templates,
    refresh_templates_table,
    tokenize,
)

CLUSTERS_TABLE = "bgl.template_clusters"

ASSIGNMENT_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "family_assignment.csv"
)

K_MIN, K_MAX = 15, 25
TOP_TERMS_FAMILY = 4
RANDOM_STATE = 42


def stage_all(frozen=False):
    from sklearn.cluster import KMeans
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics import silhouette_score

    t0 = time.time()
    refresh_templates_table()
    df = fetch_templates()
    # cluster_id lu depuis le parquet HDFS (la table peut etre
    # temporairement incompatible apres reecriture du fichier)
    local_clusters = os.path.join(
        tempfile.gettempdir(), "bgl_template_clusters_in.parquet"
    )
    webhdfs_download(
        f"{HDFS_CLUSTERS_DIR}/clusters.parquet", local_clusters
    )
    cl = pd.read_parquet(local_clusters)
    df = df.merge(cl[["template_id", "cluster_id"]], on="template_id",
                  how="left")
    print(f"[families] {len(df)} templates, "
          f"{df['cluster_id'].nunique()} clusters")

    docs = df["template"].map(tokenize).tolist()
    vec = TfidfVectorizer(min_df=2, max_df=0.8, dtype=np.float32)
    X = vec.fit_transform(docs)
    terms = np.array(vec.get_feature_names_out())

    # vecteur moyen par cluster
    clusters = sorted(df["cluster_id"].dropna().unique())
    C = np.zeros((len(clusters), X.shape[1]), dtype=np.float64)
    for i, c in enumerate(clusters):
        m = (df["cluster_id"] == c).to_numpy()
        C[i] = np.asarray(X[m].mean(axis=0)).ravel()
    norms = np.linalg.norm(C, axis=1, keepdims=True)
    C = C / np.maximum(norms, 1e-12)

    if frozen:
        fixed = pd.read_csv(ASSIGNMENT_PATH)
        c2fam = dict(zip(fixed["cluster_id"], fixed["family_id"]))
        missing = [c for c in clusters if c not in c2fam]
        if missing:
            raise RuntimeError(
                f"{len(missing)} clusters absents de family_assignment.csv "
                f"(ex. {missing[:5]}) : relancer families.py sans --frozen")
        clab = np.array([c2fam[c] for c in clusters])
        best_k = int(len(set(clab)))
        sil = {best_k: float(silhouette_score(C, clab))}
        print(f"[families] affectation figee : {best_k} familles "
              f"(silhouette {sil[best_k]:.4f})")
    else:
        # selection k par silhouette sur les centroïdes
        sil = {}
        for k in range(K_MIN, K_MAX + 1):
            km = KMeans(n_clusters=k, n_init=10, random_state=RANDOM_STATE)
            lab = km.fit_predict(C)
            s = silhouette_score(C, lab)
            sil[k] = float(s)
            print(f"[families] k={k} silhouette={s:.4f}")
        best_k = max(sil, key=sil.get)
        print(f"[families] k retenu = {best_k} "
              f"(silhouette {sil[best_k]:.4f})")

        km = KMeans(n_clusters=best_k, n_init=10, random_state=RANDOM_STATE)
        clab = km.fit_predict(C)
        c2fam = dict(zip(clusters, clab))
    df["family_id"] = df["cluster_id"].map(c2fam)

    # libelle famille = top termes de la moyenne tfidf des templates
    fam_terms = {}
    for f in sorted(set(int(x) for x in clab)):
        m = (df["family_id"] == f).to_numpy()
        centroid = np.asarray(X[m].mean(axis=0)).ravel()
        top = terms[np.argsort(centroid)[-TOP_TERMS_FAMILY:][::-1]]
        fam_terms[f] = ", ".join(top.tolist())
    df["family_label"] = df["family_id"].map(fam_terms)

    # stats par famille
    fam_stats = (
        df.groupby("family_id")
        .agg(n_templates=("template_id", "count"),
             total_cnt=("cnt", "sum"),
             labeled_cnt=("labeled_cnt", "sum"))
        .reset_index()
    )
    fam_stats["family_label"] = fam_stats["family_id"].map(fam_terms)
    fam_stats["labeled_share"] = (
        fam_stats["labeled_cnt"] / fam_stats["total_cnt"]
    )

    metrics = {
        "n_clusters": int(len(clusters)),
        "assignment": "frozen" if frozen else "kmeans",
        "k_tested": sorted(sil),
        "silhouette_scores": {str(k): v for k, v in sil.items()},
        "k_selected": int(best_k),
        "silhouette": float(sil[best_k]),
        "families": fam_stats.sort_values(
            "total_cnt", ascending=False
        ).to_dict("records"),
    }
    out_path = metrics_path("clustering", "families_metrics.json",
                            write=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False, default=str)
    print(f"[families] metriques -> {out_path}")

    # reecriture parquet + table
    out = df[
        ["template_id", "cluster_id", "family_id", "family_label",
         "top_terms"]
    ].copy() if "top_terms" in df.columns else df[
        ["template_id", "cluster_id", "family_id", "family_label"]
    ].copy()
    # recuperer top_terms depuis le parquet d'entree
    tt = dict(zip(cl["template_id"], cl["top_terms"]))
    out["top_terms"] = out["template_id"].map(tt)
    out = out[["template_id", "cluster_id", "family_id",
               "family_label", "top_terms"]]
    out["cluster_id"] = out["cluster_id"].astype("int32")
    out["family_id"] = out["family_id"].astype("int32")
    out.to_parquet(LOCAL_CLUSTERS, index=False)
    webhdfs_write_file(
        f"{HDFS_CLUSTERS_DIR}/clusters.parquet", LOCAL_CLUSTERS
    )
    recreate_clusters_table()
    print(f"[families] termine en {time.time() - t0:.0f}s")
    return metrics


def recreate_clusters_table():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {CLUSTERS_TABLE}")
    cur.execute(
        f"""CREATE EXTERNAL TABLE {CLUSTERS_TABLE} (
          template_id BIGINT,
          cluster_id INT,
          family_id INT,
          family_label STRING,
          top_terms STRING
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{HDFS_CLUSTERS_DIR}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()


def main():
    t0 = time.time()
    stage_all(frozen="--frozen" in sys.argv[1:])
    print(f"[families] termine en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    sys.exit(main())
