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
    metrics_path,
    webhdfs_write_file,
)

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "templates")
)
from drain_templates import mask_text  # noqa: E402

TEMPLATES_TABLE = "bgl.log_templates"
CLUSTERS_TABLE = "bgl.template_clusters"
HDFS_CLUSTERS_DIR = os.environ.get(
    "HDFS_CLUSTERS_DIR", "/data/bgl/ml/template_clusters"
)
LOCAL_CLUSTERS = os.path.join(
    tempfile.gettempdir(), "bgl_template_clusters.parquet"
)

K_STEP = 5
K_MAX_ABS = 150
SILHOUETTE_SAMPLE = 20000
N_INIT = 5
RANDOM_STATE = 42
TOP_TERMS = 8

_JOKER_RE = re.compile(r"<[^>]+>")
_TOKEN_RE = re.compile(r"[a-z0-9_]+")


def mask_content(text):
    """Masquage identique a drain_templates.mask_text."""
    return mask_text(str(text))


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
    cur.execute(f"REFRESH {TEMPLATES_TABLE}")  # DDL : pas de fetch
    conn.close()


def stage_cluster():
    from sklearn.cluster import AgglomerativeClustering, KMeans
    from sklearn.decomposition import TruncatedSVD
    from sklearn.feature_extraction.text import TfidfVectorizer
    from sklearn.metrics import (
        normalized_mutual_info_score,
        silhouette_score,
    )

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

    n_templates = len(df)
    k_max = int(min(K_MAX_ABS, max(10, n_templates // 3)))
    k_range = list(range(10, k_max + 1, K_STEP))
    print(f"[cluster] k testes : {k_range[0]}..{k_range[-1]}")

    # ---------- selection de k par silhouette (echantillon)
    rng = np.random.RandomState(RANDOM_STATE)
    sample_idx = (
        rng.choice(n_templates, size=min(SILHOUETTE_SAMPLE, n_templates),
                   replace=False)
        if n_templates > SILHOUETTE_SAMPLE else np.arange(n_templates)
    )
    Xs = X[sample_idx]
    sil_scores = {}
    for k in k_range:
        km = KMeans(n_clusters=k, n_init=N_INIT, random_state=RANDOM_STATE)
        lab = km.fit_predict(Xs)
        sil = silhouette_score(Xs, lab, sample_size=min(20000, len(lab)))
        sil_scores[k] = float(sil)
        print(f"[cluster] k={k} silhouette={sil:.4f}")
    best_k = max(sil_scores, key=sil_scores.get)
    best_sil = sil_scores[best_k]
    bound_hit = best_k == k_range[-1]
    print(
        f"[cluster] k retenu = {best_k} (silhouette {best_sil:.4f})"
        + (" — BORNE HAUTE ATTEINTE" if bound_hit else "")
    )

    # ---------- fit final KMeans sur toutes les donnees
    km = KMeans(n_clusters=best_k, n_init=10, random_state=RANDOM_STATE)
    labels = km.fit_predict(X)
    method = "kmeans"
    print(f"[cluster] fit KMeans en {time.time() - t0:.0f}s")

    # ---------- si la silhouette monte encore : essai agglomeratif cosinus
    agglo_info = None
    if bound_hit:
        agglo_info = _try_agglomerative(
            X, best_k, Xs, sil_scores, t0
        )
        if agglo_info and agglo_info["silhouette"] > best_sil:
            labels = agglo_info["labels"]
            method = "agglomerative_cosine"
            best_sil = agglo_info["silhouette"]
            print(
                f"[cluster] agglomeratif retenu "
                f"(silhouette {best_sil:.4f})"
            )

    # ---------- stats par cluster
    df["cluster_id"] = labels
    terms = np.array(vec.get_feature_names_out())
    top_terms_per_cluster = _top_terms(X, labels, best_k, terms)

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

    # ---------- evaluation sur les lignes ETIQUETEES uniquement
    labeled_eval = _labeled_eval(df)

    # ---------- cluster principal par label BGL
    per_label = _per_label_clusters(df)

    # ---------- verification template « rbs signal handler »
    rbs_check = _rbs_check(df)

    # ---------- clusters des 20 alertes IF sans FATAL
    alert_clusters = _if_alert_clusters(df, labels)

    metrics = {
        "n_templates": int(n_templates),
        "n_distinct_templates": int(df["template"].nunique()),
        "tfidf_features": int(X.shape[1]),
        "k_tested": k_range,
        "silhouette_scores": {str(k): v for k, v in sil_scores.items()},
        "k_selected": int(best_k),
        "silhouette": float(best_sil),
        "bound_hit": bool(bound_hit),
        "method": method,
        "agglomerative": (
            {k: v for k, v in agglo_info.items() if k != "labels"}
            if agglo_info else None
        ),
        "labeled_eval": labeled_eval,
        "per_label_main_cluster": per_label,
        "rbs_check": rbs_check,
        "clusters": clusters.sort_values(
            "total_cnt", ascending=False
        ).head(10).to_dict("records"),
        "if_alerts_no_fatal": alert_clusters,
    }
    out_path = metrics_path("clustering", write=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False, default=str)
    print(f"[cluster] metriques -> {out_path}")

    # ---------- ecriture table Impala
    out = df[["template_id", "cluster_id"]].copy()
    out["cluster_id"] = out["cluster_id"].astype("int32")
    out["top_terms"] = out["cluster_id"].map(top_terms_per_cluster)
    out.to_parquet(LOCAL_CLUSTERS, index=False)
    webhdfs_write_file(
        f"{HDFS_CLUSTERS_DIR}/clusters.parquet", LOCAL_CLUSTERS
    )
    create_clusters_table()
    print(f"[cluster] termine en {time.time() - t0:.0f}s")
    return metrics


def rank_terms(weights, terms, n):
    """n termes de plus fort poids, poids nuls exclus.

    Tri par poids decroissant (arrondi a 1e-6 pour absorber les ecarts
    de calcul flottant entre versions), puis par terme : le resultat ne
    depend pas de l'ordre de tri des ex aequo de numpy.
    """
    idx = np.flatnonzero(weights > 0)
    order = np.lexsort((terms[idx], -np.round(weights[idx], 6)))
    return terms[idx[order[:n]]].tolist()


def _top_terms(X, labels, k, terms):
    """Top termes par cluster = moyenne tfidf la plus forte."""
    out = {}
    for c in range(k):
        mask = labels == c
        if not mask.any():
            out[c] = ""
            continue
        centroid = np.asarray(X[mask].mean(axis=0)).ravel()
        out[c] = ", ".join(rank_terms(centroid, terms, TOP_TERMS))
    return out


def _try_agglomerative(X, k, Xs, sil_scores, t0):
    """KMeans a la borne haute -> essaie un agglomeratif cosinus.

    Echantillonne au plus 8000 docs (SVD 50 -> euclidien sur vecteurs
    L2-normalises ~ cosinus) puis assigne tous les docs au centroide
    le plus proche. Retourne silhouette + labels complets ou None.
    """
    from sklearn.cluster import AgglomerativeClustering
    from sklearn.decomposition import TruncatedSVD
    from sklearn.metrics import silhouette_score

    n = X.shape[0]
    sample_n = min(8000, n)
    rng = np.random.RandomState(RANDOM_STATE)
    idx = rng.choice(n, size=sample_n, replace=False) if n > sample_n \
        else np.arange(n)
    n_comp = min(50, X.shape[1] - 1)
    Xd = TruncatedSVD(
        n_components=n_comp, random_state=RANDOM_STATE
    ).fit_transform(X)
    norms = np.linalg.norm(Xd, axis=1, keepdims=True)
    Xd = Xd / np.maximum(norms, 1e-12)

    try:
        agg = AgglomerativeClustering(
            n_clusters=k, metric="euclidean", linkage="average"
        )
        sub_labels = agg.fit_predict(Xd[idx])
    except Exception as exc:  # memoire ou convergence
        print(f"[cluster] agglomeratif impossible : {exc}")
        return {"error": str(exc)}

    # centroïdes des clusters sur l'echantillon -> assignation complete
    cents = np.zeros((k, Xd.shape[1]), dtype=np.float64)
    for c in range(k):
        m = sub_labels == c
        if m.any():
            cents[c] = Xd[idx][m].mean(axis=0)
    cn = np.linalg.norm(cents, axis=1, keepdims=True)
    cents = cents / np.maximum(cn, 1e-12)
    all_labels = np.argmax(Xd @ cents.T, axis=1)

    sil = silhouette_score(
        Xd[idx], all_labels[idx], sample_size=min(20000, sample_n)
    )
    print(f"[cluster] agglomeratif cosinus : silhouette={sil:.4f}")
    return {
        "method": "agglomerative_cosine_sampled",
        "sample_size": int(sample_n),
        "n_components": int(n_comp),
        "silhouette": float(sil),
        "labels": all_labels,
    }


def _labeled_eval(df):
    """Purete et NMI sur les lignes ETIQUETEES (label <> '-').

    Chaque template est pondere par labeled_cnt et affecte a son
    top_label (approximation : label majoritaire par template).
    """
    from sklearn.metrics import normalized_mutual_info_score

    lab = df[df["labeled_cnt"] > 0]
    if lab.empty:
        return {"n_labeled_lines": 0}
    # expansion : une occurrence par ligne etiquetee
    reps = lab["labeled_cnt"].astype(int).to_numpy()
    y_clu = np.repeat(lab["cluster_id"].to_numpy(), reps)
    y_lab = np.repeat(lab["top_label"].to_numpy(), reps)

    nmi = float(normalized_mutual_info_score(y_lab, y_clu))

    # purete ponderee par cluster
    total = len(y_clu)
    purity_num = 0.0
    per_cluster = []
    for c in np.unique(y_clu):
        m = y_clu == c
        cnt_c = int(m.sum())
        vals, counts = np.unique(y_lab[m], return_counts=True)
        p = float(counts.max() / cnt_c)
        purity_num += p * cnt_c
        per_cluster.append(
            {"cluster_id": int(c), "labeled_lines": cnt_c,
             "purity": p, "dominant_label": str(vals[counts.argmax()])}
        )
    weighted_purity = purity_num / total if total else 0.0
    return {
        "n_labeled_lines": int(total),
        "n_templates_labeled": int(len(lab)),
        "purity_weighted": float(weighted_purity),
        "nmi": nmi,
        "per_cluster": sorted(
            per_cluster, key=lambda r: -r["labeled_lines"]
        )[:15],
    }


def _per_label_clusters(df):
    """Pour chaque label BGL : cluster principal et part de ses lignes."""
    lab = df[df["labeled_cnt"] > 0]
    out = []
    for label, g in lab.groupby("top_label"):
        by_clu = g.groupby("cluster_id")["labeled_cnt"].sum()
        total = int(by_clu.sum())
        best_c = int(by_clu.idxmax())
        out.append(
            {
                "label": str(label),
                "labeled_lines": total,
                "main_cluster": best_c,
                "share_in_main_cluster": float(by_clu.max() / total),
            }
        )
    out.sort(key=lambda r: -r["labeled_lines"])
    return out


def _rbs_check(df):
    """Cluster des templates 'rbs signal handler' vs 'error register'."""
    tpl_map = dict(zip(df["template_id"], df["cluster_id"]))

    def find(pat):
        rx = re.compile(pat, re.I)
        hits = df[df["template"].map(lambda t: bool(rx.search(t)))]
        return [
            {
                "template_id": int(r.template_id),
                "cluster_id": int(tpl_map[r.template_id]),
                "template": r.template[:140],
                "cnt": int(r.cnt),
            }
            for r in hits.itertuples()
        ]

    return {
        "rbs_signal_handler": find(r"rbs signal handler"),
        "error_register_state": find(r"error.*register.*state|register.*state"),
    }


def _if_alert_clusters(df, labels):
    """Associe les 20 alertes IF (metrics.json module 1) a leur cluster."""
    anomaly_metrics = metrics_path("anomaly")
    if not os.path.exists(anomaly_metrics):
        return {"error": "ml/anomaly/metrics.json absent"}
    with open(anomaly_metrics, encoding="utf-8") as f:
        am = json.load(f)
    alerts = am.get("top20_if_alerts_no_fatal", [])
    if not alerts:
        return {"n_alerts": 0}

    # comparaison au niveau des tokens (les jokers <...> et <*> sont
    # retires par tokenize -> template drain == contenu masque si le
    # template couvre le message)
    key2row = {}
    for i, r in df.iterrows():
        key2row.setdefault(tokenize(r.template), []).append(
            (r.template_id, labels[i])
        )
    results = []
    matched = 0
    for a in alerts:
        tpl = mask_content(a.get("dominant_content", ""))
        comp = a.get("dominant_component", "")
        tok = tokenize(tpl)
        hits = key2row.get(tok, [])
        hit = hits[0] if hits else None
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
