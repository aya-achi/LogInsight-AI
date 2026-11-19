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

    feat["has_label_event"] = feat.index.isin(label_minutes)
    feat = feat.reset_index(drop=True)
    return feat.sort_values("window_start").reset_index(drop=True)


FEATURE_COLS = [
    "total",
    "fatal_part",
    "error_part",
    "n_components",
    "delta_total",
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

    feat = _load_features()
    n = len(feat)
    split_idx = int(n * TRAIN_FRACTION)
    train = feat.iloc[:split_idx]
    test = feat.iloc[split_idx:]
    print(
        f"[train] {n} fenetres — train {len(train)} "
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
    preds_all = model.predict(X_all) == -1

    # ---------------- evaluation sur le test set (verite terrain)
    test_mask = np.zeros(n, dtype=bool)
    test_mask[split_idx:] = True
    y_true = feat["has_label_event"].to_numpy()[test_mask]
    y_pred = preds_all[test_mask]
    test_scores = scores_all[test_mask]

    def prf(y_t, y_p):
        return {
            "precision": float(precision_score(y_t, y_p, zero_division=0)),
            "recall": float(recall_score(y_t, y_p, zero_division=0)),
            "f1": float(f1_score(y_t, y_p, zero_division=0)),
        }

    metrics = {"isolation_forest": {}}
    metrics["isolation_forest"].update(prf(y_true, y_pred))
    metrics["isolation_forest"]["roc_auc"] = float(
        roc_auc_score(y_true, test_scores)
    )
    metrics["isolation_forest"]["pr_auc"] = float(
        average_precision_score(y_true, test_scores)
    )

    tp = int(((y_pred) & (y_true)).sum())
    fp = int(((y_pred) & (~y_true)).sum())
    fn = int(((~y_pred) & (y_true)).sum())
    tn = int(((~y_pred) & (~y_true)).sum())
    metrics["isolation_forest"]["confusion_matrix"] = {
        "tn": tn, "fp": fp, "fn": fn, "tp": tp,
    }

    # ---------------- baselines sur le test set
    test_feat = feat.iloc[split_idx:]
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

    # ---------------- evaluation par incident (minutes positives
    # consécutives, écart <= 2 min)
    test_minutes = (
        test_feat["window_start"]
        .map(lambda ts: calendar.timegm(ts.timetuple()) // 60)
        .to_numpy()
    )
    metrics["incident_eval"] = _incident_eval(
        test_minutes, y_true, y_pred
    )

    # ---------------- analyse de la fenêtre 2005-12-01 16:35
    metrics["window_2005_12_01_16_35"] = _analyze_window(
        calendar.timegm((2005, 12, 1, 16, 35, 0, 0, 0, 0)) // 60
    )

    with open(
        os.path.join(os.path.dirname(os.path.abspath(__file__)),
                     "metrics.json"), "w", encoding="utf-8"
    ) as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False)
    print("[train] metriques -> ml/anomaly/metrics.json")

    print("\n=== METRIQUES (test set, verite terrain = label<>'-' present) ===")
    m = metrics["isolation_forest"]
    print(f"fenetres test      : {int(test_mask.sum())}")
    print(f"positifs reels     : {int(y_true.sum())}")
    print(f"anomalies predites : {int(y_pred.sum())}")
    print(f"ROC-AUC            : {m['roc_auc']:.4f}")
    print(f"PR-AUC             : {m['pr_auc']:.4f}")
    print(f"precision          : {m['precision']:.4f}")
    print(f"rappel             : {m['recall']:.4f}")
    print(f"F1                 : {m['f1']:.4f}")
    cm = confusion_matrix(y_true, y_pred, labels=[False, True])
    print("matrice confusion  :")
    print(cm)
    print("\n=== BASELINES ===")
    for name, bm in metrics["baselines"].items():
        if name == "total_p99_train":
            print(f"p99 total train    : {bm:.0f}")
            continue
        print(
            f"{name:22s} P={bm['precision']:.4f} "
            f"R={bm['recall']:.4f} F1={bm['f1']:.4f}"
        )
    inc = metrics["incident_eval"]
    print("\n=== EVALUATION PAR INCIDENT ===")
    print(
        f"incidents reels    : {inc['real_incidents']} "
        f"(detectes: {inc['real_incidents_detected']})"
    )
    print(f"fausses alertes    : {inc['false_alert_incidents']}")
    print(f"minutes predites   : {inc['predicted_positive_minutes']}")

    # ---------------- ecriture des scores (toutes les fenetres)
    out = feat[
        ["window_start", "window_end", "total", "fatal_part",
         "error_part", "n_components", "delta_total"]
    ].copy()
    out["anomaly_score"] = scores_all
    out["is_anomaly"] = preds_all
    out["split"] = np.where(test_mask, "test", "train")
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
        cur.execute(stmt)
        while cur.has_result_set:
            cur.fetchall()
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
