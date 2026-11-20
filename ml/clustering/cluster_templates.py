#!/usr/bin/env python3
"""Clustering des templates BGL (module 2).

TF-IDF sur les templates (tokens hors jokers <NODE>/<HEX>/<IP>/<PATH>/<NUM>),
KMeans avec k teste de 10 a 60 (pas de 5) et choisi par silhouette
(echantillon de 20 000 templates).

Sorties :
  /data/bgl/ml/template_clusters/clusters.parquet
  table Impala bgl.template_clusters (template_id, cluster_id, top_terms)
  ml/clustering/metrics.json

Stages : cluster | all
Env    : IMPALA_HOST, IMPALA_PORT, WEBHDFS_URL, WEBHDFS_DATANODE_HOST
"""

import argparse
import json
import os
import re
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
    webhdfs_write_file,
)

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "templates")
)
from extract_templates import _PATTERNS  # noqa: E402

TEMPLATES_TABLE = "bgl.log_templates"
CLUSTERS_TABLE = "bgl.template_clusters"
HDFS_CLUSTERS_DIR = os.environ.get(
    "HDFS_CLUSTERS_DIR", "/data/bgl/ml/template_clusters"
)
LOCAL_CLUSTERS = os.path.join(
    tempfile.gettempdir(), "bgl_template_clusters.parquet"
)
METRICS_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "metrics.json"
)
ANOMALY_METRICS = os.path.join(
    os.path.dirname(os.path.abspath(__file__)),
    "..", "anomaly", "metrics.json",
)

K_RANGE = list(range(10, 61, 5))
SILHOUETTE_SAMPLE = 20000
N_INIT = 5
RANDOM_STATE = 42
TOP_TERMS = 8

_JOKER_RE = re.compile(r"<[^>]+>")
_TOKEN_RE = re.compile(r"[a-z0-9_]+")
_MASK_RES = [
    (re.compile(p), tok) for p, tok in _PATTERNS
]


def mask_content(text):
    """Replique Python du masquage Impala ( memes motifs, meme ordre)."""
    e = str(text)
    for rx, tok in _MASK_RES:
        e = rx.sub(f" {tok} ", e)
    return re.sub(r" +", " ", e).strip()


def tokenize(template):
    """Tokens du template sans les jokers <...>."""
    cleaned = _JOKER_RE.sub(" ", str(template).lower())
    return " ".join(_TOKEN_RE.findall(cleaned))


def fetch_templates():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        f"SELECT template_id, template, component, cnt, labeled_cnt, "
        f"top_label FROM {TEMPLATES_TABLE}"
    )
    rows = cur.fetchall()
    conn.close()
    return pd.DataFrame(
        rows,
        columns=[
            "template_id", "template", "component",
            "cnt", "labeled_cnt", "top_label",
        ],
    )


def refresh_templates_table():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(f"REFRESH {TEMPLATES_TABLE}")
    while cur.has_result_set:
        cur.fetchall()
    conn.close()


def stage_cluster():
    from sklearn.cluster import KMeans
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics import silhouette_score

    t0 = time.time()
    refresh_templates_table()
    df = fetch_templates()
    print(f"[cluster] {len(df)} templates charges")

    docs = df["template"].map(tokenize).tolist()
    vec = TfidfVectorizer(min_df=2, max_df=0.8, dtype=np.float32)
    X = vec.fit_transform(docs)
    print(
        f"[cluster] TF-IDF : {X.shape[0]} docs x {X.shape[1]} features "
        f"({time.time() - t0:.0f}s)"
    )

    # ---------- selection de k par silhouette (echantillon)
    rng = np.random.RandomState(RANDOM_STATE)
    sample_idx = (
        rng.choice(len(docs), size=min(SILHOUETTE_SAMPLE, len(docs)),
                   replace=False)
        if len(docs) > SILHOUETTE_SAMPLE else np.arange(len(docs))
    )
    Xs = X[sample_idx]
    sil_scores = {}
    for k in K_RANGE:
        km = KMeans(n_clusters=k, n_init=N_INIT, random_state=RANDOM_STATE)
        lab = km.fit_predict(Xs)
        sil = silhouette_score(Xs, lab, sample_size=min(20000, len(lab)))
        sil_scores[k] = float(sil)
        print(f"[cluster] k={k} silhouette={sil:.4f}")
    best_k = max(sil_scores, key=sil_scores.get)
    best_sil = sil_scores[best_k]
    print(f"[cluster] k retenu = {best_k} (silhouette {best_sil:.4f})")

    # ---------- fit final sur toutes les donnees
    km = KMeans(
        n_clusters=best_k, n_init=10, random_state=RANDOM_STATE
    )
    labels = km.fit_predict(X)
    print(f"[cluster] fit final en {time.time() - t0:.0f}s")

    # ---------- stats par cluster
    terms = np.array(vec.get_feature_names_out())
    df["cluster_id"] = labels

    # top termes par cluster (moyenne tfidf)
    top_terms_per_cluster = {}
    order = np.argsort(km.cluster_centers_.mean(axis=1))[::-1]
    for c in range(best_k):
        centroid = km.cluster_centers_[c]
        top = terms[np.argsort(centroid)[-TOP_TERMS:][::-1]]
        top_terms_per_cluster[c] = ", ".join(top.tolist())

    clusters = (
        df.groupby("cluster_id")
        .agg(
            n_templates=("template_id", "count"),
            total_cnt=("cnt", "sum"),
            labeled_cnt=("labeled_cnt", "sum"),
        )
        .reset_index()
    )
    clusters["labeled_share"] = (
        clusters["labeled_cnt"] / clusters["total_cnt"]
    )
    clusters["top_terms"] = clusters["cluster_id"].map(top_terms_per_cluster)

    # ---------- purete vs top_label (ponderee par cnt)
    purity_rows = []
    for c, g in df.groupby("cluster_id"):
        by_label = g.groupby("top_label")["cnt"].sum()
        total = by_label.sum()
        purity = float(by_label.max() / total) if total else 0.0
        purity_rows.append(
            {
                "cluster_id": int(c),
                "purity": purity,
                "total_cnt": int(total),
                "dominant_label": str(by_label.idxmax()),
            }
        )
    pur = pd.DataFrame(purity_rows)
    weighted_purity = float(
        (pur["purity"] * pur["total_cnt"]).sum() / pur["total_cnt"].sum()
    )

    # ---------- clusters des 20 alertes IF sans FATAL
    alert_clusters = _if_alert_clusters(df, labels)

    metrics = {
        "n_templates": int(len(df)),
        "n_distinct_templates": int(df["template"].nunique()),
        "tfidf_features": int(X.shape[1]),
        "k_tested": K_RANGE,
        "silhouette_scores": {str(k): v for k, v in sil_scores.items()},
        "k_selected": int(best_k),
        "silhouette": best_sil,
        "purity_vs_top_label_weighted": weighted_purity,
        "clusters": clusters.sort_values(
            "total_cnt", ascending=False
        ).head(10).to_dict("records"),
        "if_alerts_no_fatal": alert_clusters,
    }
    with open(METRICS_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False, default=str)
    print("[cluster] metriques -> ml/clustering/metrics.json")

    # ---------- ecriture table Impala
    out = df[["template_id", "cluster_id"]].copy()
    out["top_terms"] = out["cluster_id"].map(top_terms_per_cluster)
    out.to_parquet(LOCAL_CLUSTERS, index=False)
    webhdfs_write_file(
        f"{HDFS_CLUSTERS_DIR}/clusters.parquet", LOCAL_CLUSTERS
    )
    create_clusters_table()
    print(f"[cluster] termine en {time.time() - t0:.0f}s")
    return metrics


def _if_alert_clusters(df, labels):
    """Associe les 20 alertes IF (metrics.json module 1) a leur cluster."""
    if not os.path.exists(ANOMALY_METRICS):
        return {"error": "ml/anomaly/metrics.json absent"}
    with open(ANOMALY_METRICS, encoding="utf-8") as f:
        am = json.load(f)
    alerts = am.get("top20_if_alerts_no_fatal", [])
    if not alerts:
        return {"n_alerts": 0}

    key2row = {
        (r.template, r.component): (r.template_id, labels[i])
        for i, r in df.iterrows()
    }
    results = []
    matched = 0
    for a in alerts:
        tpl = mask_content(a.get("dominant_content", ""))
        comp = a.get("dominant_component", "")
        hit = key2row.get((tpl, comp))
        entry = {
            "window_start": a.get("window_start"),
            "template": tpl[:120],
            "component": comp,
        }
        if hit:
            matched += 1
            entry["template_id"], entry["cluster_id"] = hit
        else:
            entry["template_id"] = None
            entry["cluster_id"] = None
        results.append(entry)
    return {
        "n_alerts": len(alerts),
        "n_matched": matched,
        "alerts": results,
    }


def create_clusters_table():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        f"""CREATE EXTERNAL TABLE IF NOT EXISTS {CLUSTERS_TABLE} (
          template_id BIGINT,
          cluster_id INT,
          top_terms STRING
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{HDFS_CLUSTERS_DIR}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()


def stage_all():
    stage_cluster()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage", choices=["cluster", "all"], nargs="?", default="all"
    )
    args = parser.parse_args()
    t0 = time.time()
    {"cluster": stage_cluster, "all": stage_all}[args.stage]()
    print(f"[{args.stage}] termine en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    sys.exit(main())
