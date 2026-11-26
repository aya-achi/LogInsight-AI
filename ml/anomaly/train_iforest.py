#!/usr/bin/env python3
"""Phase 1 — detection d'anomalies par IsolationForest sur bgl.log_windows.

Pipeline :
  extract : lit bgl.log_windows (impyla/HS2) -> features par fenetre 1 min
            -> parquet local + upload WebHDFS /data/bgl/ml/anomaly_features
  train   : entraine sklearn IsolationForest (split temporel 80/20),
            evalue vs verite terrain (minute contenant >= 1 ligne
            bgl.logs_full avec label <> '-'), ecrit les scores
            -> parquet -> WebHDFS /data/bgl/ml/anomaly_scores
            -> table Impala externe bgl.anomaly_scores
  all     : extract + train (usage hote)
  refresh : REFRESH + COMPUTE STATS bgl.anomaly_scores

Env : IMPALA_HOST (defaut localhost), IMPALA_PORT (21050),
     WEBHDFS_URL (defaut http://localhost:9870).
"""

import argparse
import calendar
import json
import os
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request

import numpy as np
import pandas as pd
from impala.dbapi import connect

ML_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def metrics_path(module, name="metrics.json", write=False):
    """Chemin d'un fichier de metriques.

    Sans ML_METRICS_DIR : ml/<module>/<name> (depot).
    Avec ML_METRICS_DIR : <ML_METRICS_DIR>/<module>/<name> ; en lecture,
    repli sur le depot si le fichier n'y a pas encore ete produit.
    """
    repo = os.path.join(ML_ROOT, module, name)
    base = os.environ.get("ML_METRICS_DIR")
    if not base:
        return repo
    out = os.path.join(base, module, name)
    if write:
        os.makedirs(os.path.dirname(out), exist_ok=True)
        return out
    return out if os.path.exists(out) else repo

IMPALA_HOST = os.environ.get("IMPALA_HOST", "localhost")
IMPALA_PORT = int(os.environ.get("IMPALA_PORT", "21050"))
WEBHDFS_URL = os.environ.get("WEBHDFS_URL", "http://localhost:9870").rstrip("/")
HDFS_SCORES_DIR = os.environ.get(
    "HDFS_SCORES_DIR", "/data/bgl/ml/anomaly_scores"
)
HDFS_FEATURES_DIR = os.environ.get(
    "HDFS_FEATURES_DIR", "/data/bgl/ml/anomaly_features"
)
LOCAL_FEATURES = os.environ.get(
    "LOCAL_FEATURES",
    os.path.join(tempfile.gettempdir(), "bgl_anomaly_features.parquet"),
)
LOCAL_SCORES = os.path.join(tempfile.gettempdir(), "bgl_anomaly_scores.parquet")

WINDOWS_TABLE = "bgl.log_windows"
LOGS_TABLE = "bgl.logs_full"
SCORES_TABLE = "bgl.anomaly_scores"

TRAIN_FRACTION = 0.8
N_ESTIMATORS = 200
RANDOM_STATE = 42


# ------------------------------------------------------------------ impala

def impala_connect():
    return connect(
        host=IMPALA_HOST,
        port=IMPALA_PORT,
        auth_mechanism="NOSASL",
        use_ssl=False,
    )


def fetch_windows(conn):
    cur = conn.cursor()
    cur.execute(
        "SELECT window_start, window_end, `level`, component, `count` "
        f"FROM {WINDOWS_TABLE}"
    )
    rows = cur.fetchall()
    conn.close()
    df = pd.DataFrame(
        rows,
        columns=["window_start", "window_end", "level", "component", "count"],
    )
    return df


def fetch_label_minutes(conn):
    """Minutes (epoch/60) containing >= 1 parsed row with label <> '-'."""
    cur = conn.cursor()
    cur.execute(
        "SELECT DISTINCT FLOOR(CAST(`timestamp` AS BIGINT) / 60.0) "
        f"FROM {LOGS_TABLE} "
        "WHERE is_parsed = true AND label <> '-'"
    )
    rows = cur.fetchall()
    conn.close()
    return {int(r[0]) for r in rows}


# ----------------------------------------------------------------- features

def build_features(windows_df, label_minutes):
    df = windows_df.copy()
    df["count"] = df["count"].astype(np.int64)

    df["fatal_cnt"] = df["count"].where(df["level"] == "FATAL", 0)
    df["error_cnt"] = df["count"].where(df["level"] == "ERROR", 0)

    g = df.groupby("window_start", sort=True)
    feat = g.agg(
        window_end=("window_end", "max"),
        total=("count", "sum"),
        fatal=("fatal_cnt", "sum"),
        error=("error_cnt", "sum"),
        n_components=("component", "nunique"),
    ).reset_index()

    feat["fatal_part"] = feat["fatal"] / feat["total"]
    feat["error_part"] = feat["error"] / feat["total"]
    feat = feat.drop(columns=["fatal", "error"])

    # serie continue a la minute : les minutes sans logs -> total 0, ratios 0
    feat["minute_idx"] = feat["window_start"].map(
        lambda ts: calendar.timegm(ts.timetuple()) // 60
    )
    feat = feat.set_index("minute_idx").sort_index()
    full_idx = pd.RangeIndex(feat.index.min(), feat.index.max() + 1)
    feat = feat.reindex(full_idx)
    feat["window_start"] = pd.to_datetime(
        feat.index.to_numpy() * 60, unit="s", utc=True
    ).tz_convert(None)
    feat["window_end"] = feat["window_start"] + pd.Timedelta(minutes=1)
    for col in ("total", "n_components"):
        feat[col] = feat[col].fillna(0).astype(np.int64)
    for col in ("fatal_part", "error_part"):
        feat[col] = feat[col].fillna(0.0)
    feat["delta_total"] = feat["total"].diff().fillna(0).astype(np.int64)

    # minutes ecoulees depuis la minute active precedente
    is_active = feat["total"] > 0
    prev_active = (
        pd.Series(feat.index, index=feat.index)
        .where(is_active)
        .ffill()
        .shift(1)
        .to_numpy(dtype=np.float64)
    )
    mins = feat.index.to_numpy(dtype=np.int64)
    feat["minutes_since_prev_activity"] = np.where(
        np.isnan(prev_active), mins - mins[0] + 1, mins - prev_active
    ).astype(np.int64)

    feat["has_label_event"] = feat.index.isin(label_minutes)
    feat = feat.reset_index(drop=True)
    return feat.sort_values("window_start").reset_index(drop=True)


FEATURE_COLS = [
    "total",
    "fatal_part",
    "error_part",
    "n_components",
    "delta_total",
    "minutes_since_prev_activity",
]


# ------------------------------------------------------------------ webhdfs

def _hdfs_url(path):
    return f"{WEBHDFS_URL}/webhdfs/v1{path}"


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


_OPENER = urllib.request.build_opener(_NoRedirect)


def _http(method, url, data=None, headers=None):
    req = urllib.request.Request(url, data=data, method=method)
    for k, v in (headers or {}).items():
        req.add_header(k, v)
    try:
        with _OPENER.open(req, timeout=120) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as e:
        return e.code, dict(e.headers), e.read()


def webhdfs_mkdirs(path):
    parent = os.path.dirname(path.rstrip("/"))
    if parent:
        status, _, _ = _http("PUT", f"{_hdfs_url(parent)}?op=MKDIRS")
        if status not in (200, 201, 400):
            raise RuntimeError(f"MKDIRS {parent} -> HTTP {status}")


def webhdfs_delete(path):
    status, _, _ = _http("DELETE", f"{_hdfs_url(path)}?op=DELETE")
    return status


def webhdfs_write_file(hdfs_path, local_path):
    """Overwrite hdfs_path with local_path content (single file)."""
    webhdfs_mkdirs(os.path.dirname(hdfs_path))
    webhdfs_delete(hdfs_path)
    with open(local_path, "rb") as f:
        payload = f.read()
    status, headers, _ = _http(
        "PUT", f"{_hdfs_url(hdfs_path)}?op=CREATE"
    )
    if status not in (200, 201, 307, 308):
        raise RuntimeError(f"CREATE {hdfs_path} -> HTTP {status}")
    location = headers.get("Location") or headers.get("location")
    if not location:
        raise RuntimeError("WebHDFS CREATE returned no Location header")
    # WebHDFS redirige vers le DataNode (hostname docker interne) :
    # depuis l'hote, reecrire vers WEBHDFS_DATANODE_HOST (ex. localhost:9864).
    dn_host = os.environ.get("WEBHDFS_DATANODE_HOST")
    if dn_host:
        parts = urllib.parse.urlsplit(location)
        location = urllib.parse.urlunsplit(
            (parts.scheme, dn_host, parts.path, parts.query, parts.fragment)
        )
    status, _, _ = _http(
        "PUT", f"{location}&offset=0", data=payload,
        headers={"Content-Type": "application/octet-stream"},
    )
    if status not in (200, 201):
        raise RuntimeError(f"WRITE {hdfs_path} -> HTTP {status}")
    _http("POST", f"{_hdfs_url(hdfs_path)}?op=CLOSE")
    print(f"HDFS write OK: {hdfs_path} ({len(payload)} bytes)")


# ------------------------------------------------------------------ stages

def stage_extract():
    print(f"[extract] Impala {IMPALA_HOST}:{IMPALA_PORT}")
    conn = impala_connect()
    windows = fetch_windows(conn)
    conn = impala_connect()
    label_minutes = fetch_label_minutes(conn)
    print(
        f"[extract] {len(windows)} lignes log_windows "
        f"({windows['window_start'].nunique()} fenetres), "
        f"{len(label_minutes)} minutes avec label"
    )

    feat = build_features(windows, label_minutes)
    feat.to_parquet(LOCAL_FEATURES, index=False)
    print(f"[extract] features -> {LOCAL_FEATURES} ({len(feat)} fenetres)")
    webhdfs_write_file(
        f"{HDFS_FEATURES_DIR}/features.parquet", LOCAL_FEATURES
    )
    return feat


def _load_features():
    if not os.path.exists(LOCAL_FEATURES):
        raise RuntimeError(
            f"{LOCAL_FEATURES} absent — lancer 'extract' avant 'train'."
        )
    return pd.read_parquet(LOCAL_FEATURES)


def _best_f1_threshold(y_true, scores):
    """Seuil maximisant le F1 sur un jeu de validation (tri par score desc)."""
    order = np.argsort(-scores, kind="stable")
    ys = y_true[order].astype(np.int64)
    ss = scores[order]
    tp_cum = np.cumsum(ys)
    fp_cum = np.cumsum(1 - ys)
    total_pos = int(ys.sum())
    fn = total_pos - tp_cum
    denom = 2 * tp_cum + fp_cum + fn
    f1 = np.where(denom > 0, 2 * tp_cum / denom, 0.0)
    best = int(np.argmax(f1))
    return float(ss[best]), float(f1[best])


def _precision_at_k(y_true, scores, k):
    order = np.argsort(-scores, kind="stable")[:k]
    return float(y_true[order].mean()) if len(order) else 0.0


def _dominant_content(minute_idxs):
    """Composant et contenu dominants par minute (sur bgl.logs_full)."""
    if not minute_idxs:
        return {}
    conn = impala_connect()
    cur = conn.cursor()
    lst = ",".join(str(int(m)) for m in minute_idxs)
    cur.execute(
        "SELECT FLOOR(CAST(`timestamp` AS BIGINT) / 60.0) AS m, "
        "component, content FROM "
        f"{LOGS_TABLE} WHERE is_parsed = true "
        f"AND FLOOR(CAST(`timestamp` AS BIGINT) / 60.0) IN ({lst})"
    )
    rows = cur.fetchall()
    conn.close()
    df = pd.DataFrame(rows, columns=["m", "component", "content"])
    out = {}
    for m, g in df.groupby("m"):
        comp = g["component"].value_counts()
        cont = g.groupby(["component", "content"]).size()
        top_cont = cont.idxmax()
        out[int(m)] = {
            "dominant_component": str(comp.idxmax()),
            "dominant_component_count": int(comp.iloc[0]),
            "minute_total": int(len(g)),
            "dominant_content": str(top_cont[1])[:200],
            "dominant_content_component": str(top_cont[0]),
            "dominant_content_count": int(cont.iloc[0]),
        }
    return out


# Composants BGL legitimes (champ component bien forme dans le format
# "... <node_repeat> RAS <component> <level> <content>"). Les valeurs
# 'FATAL', 'iar', 'a', '0' sont des desalignements de parsing sur des
# lignes de continuation ou des lignes "RAS KERNEL FATAL ...".
VALID_BGL_COMPONENTS = {
    "APP", "BGLMASTER", "CMCS", "DISCOVERY", "HARDWARE", "KERNEL",
    "LINKCARD", "MMCS", "MONITOR", "SERV_NET",
}


def _component_audit():
    """Lignes de logs_full dont le composant n'est pas un composant BGL."""
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        f"SELECT component, COUNT(*) FROM {LOGS_TABLE} "
        "WHERE is_parsed = true GROUP BY component "
        "ORDER BY 2 DESC"
    )
    comp_counts = [(str(r[0]), int(r[1])) for r in cur.fetchall()]
    conn.close()
    valid = VALID_BGL_COMPONENTS
    outside = [(c, n) for c, n in comp_counts if c not in valid]
    n_outside = sum(n for _, n in outside)

    examples = []
    if outside:
        conn = impala_connect()
        cur = conn.cursor()
        bad = ",".join(
            "'" + c.replace("'", "''") + "'" for c, _ in outside
        )
        cur.execute(
            f"SELECT log_id, component, content FROM {LOGS_TABLE} "
            "WHERE is_parsed = true "
            f"AND component IN ({bad}) LIMIT 5"
        )
        examples = [
            {"log_id": r[0], "component": r[1],
             "content": (r[2] or "")[:160]}
            for r in cur.fetchall()
        ]
        conn.close()
    return {
        "reference_components": sorted(valid),
        "distinct_components_seen": len(comp_counts),
        "rows_outside_valid_components": int(n_outside),
        "outside_components": [
            {"component": c, "count": n} for c, n in outside
        ],
        "examples": examples,
    }


def stage_train():
    from sklearn.ensemble import IsolationForest
    from sklearn.metrics import (
        average_precision_score,
        confusion_matrix,
        f1_score,
        precision_score,
        recall_score,
        roc_auc_score,
    )

    feat_all = _load_features()
    feat = feat_all[feat_all["total"] > 0].reset_index(drop=True)
    feat["minute_idx"] = feat["window_start"].map(
        lambda ts: calendar.timegm(ts.timetuple()) // 60
    )
    n = len(feat)
    split_idx = int(n * TRAIN_FRACTION)
    train = feat.iloc[:split_idx]
    test = feat.iloc[split_idx:]
    print(
        f"[train] {len(feat_all)} minutes continues -> "
        f"{n} minutes actives (total>0) ; train {len(train)} "
        f"({train['window_start'].min()} -> {train['window_start'].max()}), "
        f"test {len(test)} ({test['window_start'].min()} -> "
        f"{test['window_start'].max()})"
    )

    X_train = train[FEATURE_COLS].to_numpy(dtype=np.float64)
    X_all = feat[FEATURE_COLS].to_numpy(dtype=np.float64)

    model = IsolationForest(
        n_estimators=N_ESTIMATORS,
        random_state=RANDOM_STATE,
    )
    model.fit(X_train)

    scores_all = -model.score_samples(X_all)  # plus haut = plus anormal

    # ---------------- split train / validation / test
    val_start = int(len(train) * 0.9)
    val = train.iloc[val_start:]
    val_idx = np.arange(val_start, len(train))
    test_idx = np.arange(split_idx, n)

    # seuil sur les 10 % finaux du train (validation temporelle)
    y_val = val["has_label_event"].to_numpy()
    s_val = scores_all[val_idx]
    threshold, val_f1 = _best_f1_threshold(y_val, s_val)
    print(
        f"[train] seuil F1-max sur validation : {threshold:.4f} "
        f"(F1 val = {val_f1:.4f})"
    )

    # ---------------- evaluation sur le test set (verite terrain)
    y_true = feat["has_label_event"].to_numpy()[test_idx]
    test_scores = scores_all[test_idx]
    y_pred = test_scores > threshold
    test_feat = feat.iloc[test_idx]

    def prf(y_t, y_p):
        return {
            "precision": float(precision_score(y_t, y_p, zero_division=0)),
            "recall": float(recall_score(y_t, y_p, zero_division=0)),
            "f1": float(f1_score(y_t, y_p, zero_division=0)),
        }

    metrics = {
        "config": {
            "active_minutes_only": True,
            "feature_cols": FEATURE_COLS,
            "threshold_selection": "last 10% of train, max F1",
            "threshold": threshold,
            "validation_f1": val_f1,
            "n_train": int(len(train)),
            "n_val": int(len(val)),
            "n_test": int(len(test)),
            "n_active_minutes": int(n),
            "n_continuous_minutes": int(len(feat_all)),
        },
        "isolation_forest": {},
    }
    metrics["isolation_forest"].update(prf(y_true, y_pred))
    metrics["isolation_forest"]["roc_auc"] = float(
        roc_auc_score(y_true, test_scores)
    )
    metrics["isolation_forest"]["pr_auc"] = float(
        average_precision_score(y_true, test_scores)
    )
    metrics["isolation_forest"]["precision_at_50"] = _precision_at_k(
        y_true, test_scores, 50
    )
    metrics["isolation_forest"]["precision_at_100"] = _precision_at_k(
        y_true, test_scores, 100
    )

    tp = int(((y_pred) & (y_true)).sum())
    fp = int(((y_pred) & (~y_true)).sum())
    fn = int(((~y_pred) & (y_true)).sum())
    tn = int(((~y_pred) & (~y_true)).sum())
    metrics["isolation_forest"]["confusion_matrix"] = {
        "tn": tn, "fp": fp, "fn": fn, "tp": tp,
    }

    # ---------------- baselines sur le test set
    p99_total = float(train["total"].quantile(0.99))
    baselines = {
        "fatal_ratio_gt_0": test_feat["fatal_part"] > 0,
        "error_ratio_gt_0.5": test_feat["error_part"] > 0.5,
        "total_gt_p99_train": test_feat["total"] > p99_total,
    }
    metrics["baselines"] = {"total_p99_train": p99_total}
    for name, mask in baselines.items():
        metrics["baselines"][name] = prf(
            y_true, mask.to_numpy(dtype=bool)
        )

    # ---------------- mode hybride
    fatal_pos = (test_feat["fatal_part"] > 0).to_numpy()
    if_pos = (test_scores > threshold) & ~fatal_pos
    y_hybrid = fatal_pos | if_pos
    metrics["hybrid"] = {
        "rule": "fatal_part > 0 OR (anomaly_score > seuil AND fatal_part = 0)",
        **prf(y_true, y_hybrid),
        "alerts_iforest_only": int(if_pos.sum()),
        "alerts_fatal_only": int((fatal_pos & ~if_pos).sum()),
    }

    # ---------------- evaluation par incident (minutes positives
    # consécutives, écart <= 2 min)
    test_minutes = test_feat["minute_idx"].to_numpy()
    metrics["incident_eval"] = _incident_eval(
        test_minutes, y_true, y_pred
    )

    # ---------------- 20 meilleures alertes IF avec fatal_part = 0
    cand = test_feat[
        (test_scores > threshold) & (test_feat["fatal_part"] == 0)
    ].copy()
    cand["anomaly_score"] = test_scores[
        (test_scores > threshold) & (test_feat["fatal_part"] == 0)
    ]
    top20 = cand.nlargest(20, "anomaly_score")
    dom = _dominant_content(top20["minute_idx"].tolist())
    top20_alerts = []
    for _, r in top20.iterrows():
        m = int(r["minute_idx"])
        entry = {
            "window_start": str(r["window_start"]),
            "total": int(r["total"]),
            "error_part": float(r["error_part"]),
            "n_components": int(r["n_components"]),
            "anomaly_score": float(r["anomaly_score"]),
            "has_label_event": bool(r["has_label_event"]),
        }
        entry.update(dom.get(m, {}))
        top20_alerts.append(entry)
    metrics["top20_if_alerts_no_fatal"] = top20_alerts

    # ---------------- audit des composants
    metrics["component_audit"] = _component_audit()

    # ---------------- analyse de la fenêtre 2005-12-01 16:35
    metrics["window_2005_12_01_16_35"] = _analyze_window(
        calendar.timegm((2005, 12, 1, 16, 35, 0, 0, 0, 0)) // 60
    )

    out_path = metrics_path("anomaly", write=True)
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False, default=str)
    print(f"[train] metriques -> {out_path}")

    print("\n=== METRIQUES IF (test, minutes actives, seuil F1-max) ===")
    m = metrics["isolation_forest"]
    print(f"seuil               : {threshold:.4f} (F1 val {val_f1:.4f})")
    print(f"fenetres test       : {int(len(y_true))}")
    print(f"positifs reels      : {int(y_true.sum())}")
    print(f"alertes             : {int(y_pred.sum())}")
    print(f"ROC-AUC             : {m['roc_auc']:.4f}")
    print(f"PR-AUC              : {m['pr_auc']:.4f}")
    print(f"precision@50        : {m['precision_at_50']:.4f}")
    print(f"precision@100       : {m['precision_at_100']:.4f}")
    print(f"precision           : {m['precision']:.4f}")
    print(f"rappel              : {m['recall']:.4f}")
    print(f"F1                  : {m['f1']:.4f}")
    print("matrice confusion   :")
    print(confusion_matrix(y_true, y_pred, labels=[False, True]))
    print("\n=== BASELINES ===")
    for name, bm in metrics["baselines"].items():
        if name == "total_p99_train":
            print(f"p99 total train     : {bm:.0f}")
            continue
        print(
            f"{name:22s} P={bm['precision']:.4f} "
            f"R={bm['recall']:.4f} F1={bm['f1']:.4f}"
        )
    h = metrics["hybrid"]
    print("\n=== MODE HYBRIDE ===")
    print(
        f"P={h['precision']:.4f} R={h['recall']:.4f} F1={h['f1']:.4f} "
        f"(alertes IF-seules={h['alerts_iforest_only']}, "
        f"FATAL-seules={h['alerts_fatal_only']})"
    )
    inc = metrics["incident_eval"]
    print("\n=== EVALUATION PAR INCIDENT ===")
    print(
        f"incidents reels     : {inc['real_incidents']} "
        f"(detectes: {inc['real_incidents_detected']})"
    )
    print(f"fausses alertes     : {inc['false_alert_incidents']}")
    ca = metrics["component_audit"]
    print("\n=== AUDIT COMPOSANTS ===")
    print(
        f"composants distincts : {ca['distinct_components_seen']}, "
        f"lignes hors liste BGL : {ca['rows_outside_valid_components']}"
    )
    for e in ca["examples"][:5]:
        print(f"  ex: {e['component']!r} log_id={e['log_id']} "
              f"{e['content'][:80]!r}")

    # ---------------- ecriture des scores (minutes actives uniquement)
    out = feat[
        ["window_start", "window_end", "total", "fatal_part",
         "error_part", "n_components", "delta_total"]
    ].copy()
    out["anomaly_score"] = scores_all
    out["is_anomaly"] = scores_all > threshold
    out["split"] = np.where(
        np.arange(n) >= split_idx, "test", "train"
    )
    out["has_label_event"] = feat["has_label_event"].to_numpy()
    out.to_parquet(LOCAL_SCORES, index=False)

    webhdfs_write_file(f"{HDFS_SCORES_DIR}/scores.parquet", LOCAL_SCORES)
    create_scores_table()
    print(f"[train] scores -> {HDFS_SCORES_DIR}/scores.parquet")
    return out


def _group_incidents(minutes, flags, max_gap=2):
    """Regroupe les minutes flaggees en incidents (ecart <= max_gap min).

    minutes : array d'indices minute croissants ; flags : bool array.
    Retourne la liste des groupes (listes d'indices dans `minutes`).
    """
    groups = []
    cur = []
    prev = None
    for i, (m, f) in enumerate(zip(minutes, flags)):
        if not f:
            continue
        if prev is not None and m - prev <= max_gap:
            cur.append(i)
        else:
            if cur:
                groups.append(cur)
            cur = [i]
        prev = m
    if cur:
        groups.append(cur)
    return groups


def _incident_eval(test_minutes, y_true, y_pred):
    """Evaluation par incident sur le test set.

    Incident reel = groupe de minutes y_true consecutives (ecart <= 2 min).
    Un incident est detecte si >= 1 de ses minutes est predite anormale.
    Une fausse alerte = groupe de minutes predites sans aucune minute reelle.
    """
    real_groups = _group_incidents(test_minutes, y_true)
    pred_groups = _group_incidents(test_minutes, y_pred)

    detected = 0
    for g in real_groups:
        if any(y_pred[i] for i in g):
            detected += 1

    false_alerts = 0
    for g in pred_groups:
        if not any(y_true[i] for i in g):
            false_alerts += 1

    return {
        "real_incidents": len(real_groups),
        "real_incidents_detected": detected,
        "incident_recall": (
            detected / len(real_groups) if real_groups else 0.0
        ),
        "false_alert_incidents": false_alerts,
        "predicted_positive_minutes": int(y_pred.sum()),
        "gap_minutes": 2,
    }


def _analyze_window(minute_idx):
    """Analyse d'une minute precise dans bgl.logs_full."""
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        "SELECT COUNT(*), COUNT(DISTINCT label) "
        f"FROM {LOGS_TABLE} "
        "WHERE is_parsed = true AND label <> '-' "
        f"AND FLOOR(CAST(`timestamp` AS BIGINT) / 60.0) = {minute_idx}"
    )
    labeled, n_labels = cur.fetchone()
    cur.execute(
        "SELECT component, COUNT(*) AS c FROM "
        f"(SELECT component FROM {LOGS_TABLE} "
        f" WHERE is_parsed = true "
        f" AND FLOOR(CAST(`timestamp` AS BIGINT) / 60.0) = {minute_idx}) t "
        "GROUP BY component ORDER BY c DESC LIMIT 5"
    )
    top_components = [{"component": r[0], "count": int(r[1])}
                      for r in cur.fetchall()]
    cur.execute(
        "SELECT component, content, COUNT(*) AS c FROM "
        f"(SELECT component, content FROM {LOGS_TABLE} "
        f" WHERE is_parsed = true "
        f" AND FLOOR(CAST(`timestamp` AS BIGINT) / 60.0) = {minute_idx}) t "
        "GROUP BY component, content ORDER BY c DESC LIMIT 5"
    )
    top_contents = [
        {"component": r[0], "content": r[1], "count": int(r[2])}
        for r in cur.fetchall()
    ]
    conn.close()
    return {
        "minute_idx": minute_idx,
        "labeled_lines": int(labeled),
        "distinct_labels": int(n_labels),
        "top_components": top_components,
        "top_contents": top_contents,
    }


def create_scores_table():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        f"""CREATE EXTERNAL TABLE IF NOT EXISTS {SCORES_TABLE} (
          window_start TIMESTAMP,
          window_end TIMESTAMP,
          total BIGINT,
          fatal_part DOUBLE,
          error_part DOUBLE,
          n_components BIGINT,
          delta_total BIGINT,
          anomaly_score DOUBLE,
          is_anomaly BOOLEAN,
          split STRING,
          has_label_event BOOLEAN
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{HDFS_SCORES_DIR}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()
    print(f"[train] table {SCORES_TABLE} prete")


def stage_refresh():
    conn = impala_connect()
    cur = conn.cursor()
    for stmt in (
        f"REFRESH {SCORES_TABLE}",
        f"COMPUTE STATS {SCORES_TABLE}",
    ):
        cur.execute(stmt)  # DDL sans resultat : pas de fetch
    conn.close()
    print(f"[refresh] {SCORES_TABLE} OK")


def stage_all():
    stage_extract()
    stage_train()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage", choices=["extract", "train", "all", "refresh"],
        nargs="?", default="all",
    )
    args = parser.parse_args()
    t0 = time.time()
    {
        "extract": stage_extract,
        "train": stage_train,
        "all": stage_all,
        "refresh": stage_refresh,
    }[args.stage]()
    print(f"[{args.stage}] termine en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    sys.exit(main())
