"""
LogInsight AI — Dashboard backend.

Flask + impyla (Impala HS2). Serves a single-page analytical dashboard and a
JSON API backed by the real Hive/Impala tables produced by the Spark pipeline.

Run from the repository root:
    python dashboard/app.py
Then open http://localhost:5000
"""

import json
import os
import re
import threading
import time
import urllib.parse
import urllib.request
from collections import OrderedDict
from datetime import datetime, timedelta, timezone

from flask import Flask, jsonify, request, send_from_directory
from impala.dbapi import connect
from impala.error import OperationalError

IMPALA_HOST = os.environ.get("IMPALA_HOST", "localhost")
IMPALA_PORT = int(os.environ.get("IMPALA_PORT", "21050"))

# Tables the dashboard is allowed to query (whitelist — no arbitrary SQL input).
ALLOWED_TABLES = {
    "bgl.logs_full": "Dataset complet v2 — 4 747 963 lignes BGL",
    "bgl.logs_full_partitioned": "Dataset complet — partitionné par pdate (flux live)",
}
DEFAULT_TABLE = "bgl.logs_full"

# ------------------------------------------------- streaming monitor config
STREAM_TOPIC = os.environ.get("STREAM_TOPIC", "bgl-logs-full-v2")
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:19092")
STREAM_APP_NAME = os.environ.get("STREAM_APP_NAME", "BGL-Log-Streaming")
SPARK_MASTER_JSON = os.environ.get("SPARK_MASTER_JSON",
                                   "http://localhost:18080/json/")
WEBHDFS_URL = os.environ.get("WEBHDFS_URL", "http://localhost:9870")
STREAM_CHECKPOINT = "/checkpoints/bgl_v2"
STREAM_OUTPUT = "/data/bgl/parquet_v2"
STREAM_TABLE = "bgl.logs_full"

# TTL caches — the streaming view polls every few seconds but several
# sources (Impala COUNT, Kafka offsets, HDFS listings) are not free.
_cache = {}
_cache_lock = threading.Lock()
_kafka_consumer = None
_kafka_lock = threading.Lock()


def _cached(key, ttl, fn):
    now = time.time()
    with _cache_lock:
        hit = _cache.get(key)
        if hit and now - hit[0] < ttl:
            return hit[1]
    value = fn()
    with _cache_lock:
        _cache[key] = (now, value)
    return value


def _json_cached(key, ttl, fn):
    """JSON response served from a short TTL cache.

    Values stay exact — only the Impala round-trip is skipped. The X-Cache
    header lets the frontend indicate when data came from the cache.
    Keys must be prefixed "resp:" to avoid colliding with raw _cached values.
    """
    now = time.time()
    with _cache_lock:
        entry = _cache.get(key)
        hit = bool(entry and now - entry[0] < ttl)
        value = entry[1].get("__v__") if hit else None
    if not hit:
        value = fn()
        with _cache_lock:
            _cache[key] = (now, {"__v__": value})
    resp = jsonify(value)
    resp.headers["X-Cache"] = "hit" if hit else "miss"
    return resp


def _http_json(url, timeout=6):
    req = urllib.request.Request(url, headers={"Accept": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.load(resp)


def _webhdfs_list(path):
    url = (f"{WEBHDFS_URL}/webhdfs/v1{urllib.parse.quote(path, safe='/')}"
           "?op=LISTSTATUS")
    with urllib.request.urlopen(url, timeout=10) as resp:
        payload = json.load(resp)
    return payload.get("FileStatuses", {}).get("FileStatus", [])


def _kafka_offsets():
    """End offsets per partition for the streaming topic (log end = produced)."""
    global _kafka_consumer
    try:
        from kafka import KafkaConsumer, TopicPartition
    except ImportError:
        return {"reachable": False,
                "error": "kafka-python non installé (pip install kafka-python)"}
    try:
        with _kafka_lock:
            if _kafka_consumer is None:
                _kafka_consumer = KafkaConsumer(
                    bootstrap_servers=KAFKA_BOOTSTRAP,
                    enable_auto_commit=False,
                    request_timeout_ms=5000,
                )
            consumer = _kafka_consumer
            partitions = sorted(consumer.partitions_for_topic(STREAM_TOPIC) or [])
            if not partitions:
                return {"reachable": False, "error": f"topic {STREAM_TOPIC} introuvable"}
            tps = [TopicPartition(STREAM_TOPIC, p) for p in partitions]
            consumer.assign(tps)
            ends = consumer.end_offsets(tps)
        per_partition = [
            {"partition": tp.partition, "end_offset": ends.get(tp, 0)}
            for tp in tps
        ]
        return {
            "reachable": True,
            "topic": STREAM_TOPIC,
            "bootstrap": KAFKA_BOOTSTRAP,
            "partitions": per_partition,
            "total_end_offset": sum(p["end_offset"] for p in per_partition),
        }
    except Exception as e:  # noqa: BLE001
        return {"reachable": False, "error": str(e)}


def _spark_app_state():
    """State of the streaming Spark application from the standalone master."""
    try:
        data = _http_json(SPARK_MASTER_JSON, timeout=6)
    except Exception as e:  # noqa: BLE001
        return {"reachable": False, "error": str(e)}
    apps = data.get("activeapps", []) + data.get("completedapps", [])
    match = next((a for a in apps if a.get("name") == STREAM_APP_NAME), None)
    workers = data.get("workers", [])
    out = {
        "reachable": True,
        "master": SPARK_MASTER_JSON,
        "workers_alive": data.get("aliveworkers", len(workers)),
        "worker_cores": data.get("cores"),
        "worker_cores_used": data.get("coresused"),
        "app_found": match is not None,
    }
    if match:
        out.update({
            "app_id": match.get("id"),
            "state": match.get("state"),
            "started_at": match.get("submitdate"),
            "duration_ms": match.get("duration"),
            "cores": match.get("cores"),
            "user": match.get("user"),
        })
    return out


def _hdfs_metrics():
    """Checkpoint commit count + Parquet output stats via WebHDFS."""
    out = {"checkpoint": {}, "output": {}}
    try:
        commits = _webhdfs_list(f"{STREAM_CHECKPOINT}/commits")
        files = [c for c in commits if c.get("type") == "FILE"]
        ids = []
        latest = None
        for c in files:
            try:
                ids.append(int(c.get("pathSuffix", "-1")))
            except ValueError:
                pass
            if latest is None or c.get("modificationTime", 0) > latest.get("modificationTime", 0):
                latest = c
        out["checkpoint"] = {
            "path": STREAM_CHECKPOINT,
            "commits": len(files),
            "last_batch_id": max(ids) if ids else None,
            "last_commit_at": (
                datetime.fromtimestamp(latest["modificationTime"] / 1000,
                                       tz=timezone.utc).isoformat()
                if latest else None),
        }
    except Exception as e:  # noqa: BLE001
        out["checkpoint"] = {"path": STREAM_CHECKPOINT, "error": str(e)}
    try:
        entries = _webhdfs_list(STREAM_OUTPUT)
        files = [e for e in entries if e.get("type") == "FILE"
                 and str(e.get("pathSuffix", "")).endswith(".parquet")]
        latest = max((e.get("modificationTime", 0) for e in files), default=0)
        out["output"] = {
            "path": STREAM_OUTPUT,
            "files": len(files),
            "bytes": sum(e.get("length", 0) for e in files),
            "last_write_at": (
                datetime.fromtimestamp(latest / 1000, tz=timezone.utc).isoformat()
                if latest else None),
        }
    except Exception as e:  # noqa: BLE001
        out["output"] = {"path": STREAM_OUTPUT, "error": str(e)}
    return out


def _persisted_rows():
    """Rows persisted in the Impala table — expensive, cached 120 s."""
    def _count():
        _, rows = query(f"SELECT COUNT(*) FROM {STREAM_TABLE}")
        return rows[0][0] if rows else None
    try:
        return _cached("stream_rows", 120, _count)
    except Exception:  # noqa: BLE001
        return None


app = Flask(__name__, static_folder="static", static_url_path="/static")

# Impala reserved words used as column names must be backtick-quoted.
Q = {"time": "`time`", "date": "`date`", "level": "`level`",
     "type": "`type`", "timestamp": "`timestamp`"}

def q(col):
    return Q.get(col, col)


# ------------------------------------------------------------ connection

def get_conn():
    return connect(host=IMPALA_HOST, port=IMPALA_PORT, auth_mechanism="NOSASL")


# Single-process Flask (app.run threaded): one global lock serializes every
# Impala query so the daemon's small memory reservation budget is never
# oversubscribed by concurrent dashboard requests.
_impala_lock = threading.Lock()

# Retry policy: memory-reservation failures only, one extra attempt.
_IMPALA_MAX_ATTEMPTS = 2
_IMPALA_RETRY_DELAY = 1.5


def _is_memory_error(exc):
    msg = str(exc).lower()
    return "memory" in msg or "reserv" in msg


def query(sql):
    """Run a read-only statement and return (columns, rows).

    execute() and fetchall() are serialized through _impala_lock; the
    connection is always closed, even on error. Memory-reservation
    OperationalErrors are retried once after ~1.5 s — every other error
    propagates immediately.
    """
    if not re.match(r"^\s*(select|with|show|describe)\b", sql, re.IGNORECASE):
        raise ValueError("read-only endpoint")
    for attempt in range(_IMPALA_MAX_ATTEMPTS):
        con = get_conn()
        try:
            with _impala_lock:
                cur = con.cursor()
                try:
                    cur.execute(sql)
                    cols = ([d[0] for d in cur.description]
                            if cur.description else [])
                    return cols, cur.fetchall()
                finally:
                    cur.close()
        except OperationalError as e:
            if attempt + 1 < _IMPALA_MAX_ATTEMPTS and _is_memory_error(e):
                time.sleep(_IMPALA_RETRY_DELAY)
                continue
            raise
        finally:
            con.close()


def esc(value):
    return "'" + str(value).replace("'", "''") + "'"


# ------------------------------------------------------- filter handling

BUSINESS_COLS = ["label", "timestamp", "date", "node", "time", "node_repeat",
                 "type", "component", "level", "content"]


def build_where():
    """Build a WHERE clause from the shared global filters.

    Returns (where_sql, meta_dict). All values are escaped literals; column
    names come from a fixed whitelist.
    """
    clauses = []
    meta = {}

    for col in ("level", "component", "node", "type", "label"):
        v = request.args.get(col, "").strip()
        if v:
            if col == "label" and v == "unlabeled":
                clauses.append("label = '-'")
                meta["label"] = "unlabeled (-)"
            else:
                clauses.append(f"{q(col)} = {esc(v)}")
                meta[col] = v

    parsed = request.args.get("parsed", "")
    if parsed == "true":
        clauses.append("is_parsed")
        meta["parsed"] = "parsées"
    elif parsed == "false":
        clauses.append("NOT is_parsed")
        meta["parsed"] = "non parsées"

    date_from = request.args.get("from", "").strip()
    date_to = request.args.get("to", "").strip()
    if re.match(r"^\d{4}\.\d{2}\.\d{2}$", date_from):
        clauses.append(f"{q('date')} >= {esc(date_from)}")
        meta["from"] = date_from
    if re.match(r"^\d{4}\.\d{2}\.\d{2}$", date_to):
        clauses.append(f"{q('date')} <= {esc(date_to)}")
        meta["to"] = date_to

    qtext = request.args.get("q", "").strip()
    if qtext:
        like = esc("%" + qtext + "%")
        clauses.append(f"(raw_log LIKE {like} OR content LIKE {like})")
        meta["q"] = qtext

    return (" AND ".join(clauses) if clauses else "1=1"), meta


def current_table():
    t = request.args.get("table", DEFAULT_TABLE)
    return t if t in ALLOWED_TABLES else DEFAULT_TABLE


def rows_to_dicts(cols, rows):
    return [dict(zip(cols, r)) for r in rows]


def jsonify_rows(rows):
    out = []
    for r in rows:
        rec = {}
        for k, v in r.items():
            if hasattr(v, "isoformat"):
                rec[k] = v.isoformat()
            else:
                rec[k] = v
        out.append(rec)
    return out


# ------------------------------------------------------------ endpoints

@app.route("/api/streaming/status")
def api_streaming_status():
    """Technical metrics for the Kafka → Spark Streaming → HDFS pipeline.

    Every sub-source is isolated: a failure yields reachable=false for that
    service only — the frontend must display 'indisponible', never a guess.
    """
    spark = _spark_app_state()
    kafka = _cached("stream_kafka", 8, _kafka_offsets)
    hdfs = _cached("stream_hdfs", 8, _hdfs_metrics)
    rows = _persisted_rows()

    total_produced = kafka.get("total_end_offset") if kafka.get("reachable") else None
    lag = None
    if total_produced is not None and rows is not None:
        lag = max(0, total_produced - rows)

    state = "UNKNOWN"
    if spark.get("reachable"):
        app_state = (spark.get("state") or "").upper()
        if app_state == "RUNNING":
            state = "RUNNING"
        elif spark.get("app_found"):
            state = "STOPPED"
        else:
            state = "STOPPED"  # app not registered on the master at all

    return jsonify({
        "ok": True,
        "checked_at": datetime.now(tz=timezone.utc).isoformat(),
        "consumer_status": state,
        "spark": spark,
        "kafka": kafka,
        "hdfs": hdfs,
        "persisted": {
            "table": STREAM_TABLE,
            "rows": rows,
            "lag_estimate": lag,
            "lag_note": ("estimé = offsets Kafka produits − lignes persistées "
                         "dans Impala" if lag is not None else None),
        },
    })


@app.route("/api/streaming/recent-logs")
def api_streaming_recent_logs():
    """Latest ingested logs by kafka_timestamp (ingestion time, not event time).

    Two-step Impala query to stay bounded: MAX(kafka_timestamp), then a tight
    window around it. Cached 45 s — the timestamp column scan is not free.
    """
    def _fetch():
        _, mx = query(f"SELECT MAX(kafka_timestamp) FROM {STREAM_TABLE}")
        if not mx or mx[0][0] is None:
            return {"last_ingest_at": None, "records": []}
        max_ts = mx[0][0]
        if isinstance(max_ts, str):
            max_ts = datetime.fromisoformat(max_ts)
        start = max_ts - timedelta(seconds=20)
        fmt_ts = "%Y-%m-%d %H:%M:%S.%f"
        _, rows = query(f"""
            SELECT log_id, kafka_timestamp, is_parsed, label, component,
                   {q('level')} AS lvl, content
            FROM {STREAM_TABLE}
            WHERE kafka_timestamp >= {esc(start.strftime(fmt_ts)[:-3])}
              AND kafka_timestamp <= {esc(max_ts.strftime(fmt_ts)[:-3])}
            ORDER BY kafka_timestamp DESC
            LIMIT 20
        """)
        cols = ["log_id", "kafka_timestamp", "is_parsed", "label",
                "component", "level", "content"]
        records = jsonify_rows([dict(zip(cols, r)) for r in rows])
        return {
            "last_ingest_at": max_ts.isoformat(),
            "window_seconds": 20,
            "records": records,
        }
    try:
        data = _cached("stream_recent", 45, _fetch)
        return jsonify({"ok": True, **data})
    except Exception as e:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(e), "records": []}), 503


@app.route("/api/health")
def api_health():
    def _compute():
        _, rows = query(f"SELECT COUNT(*) FROM {current_table()}")
        return {"ok": True, "impala": f"{IMPALA_HOST}:{IMPALA_PORT}",
                "table": current_table(), "rows": rows[0][0]}
    try:
        return _json_cached(("resp:health", current_table()), 30, _compute)
    except Exception as e:  # noqa: BLE001
        return jsonify({"ok": False, "error": str(e)}), 503


@app.route("/api/meta")
def api_meta():
    """Provenance + couverture temporelle (non filtré)."""
    def _compute():
        out = {"tables": ALLOWED_TABLES, "current": current_table()}
        counts = {}
        for t in ALLOWED_TABLES:
            try:
                _, r = query(f"SELECT COUNT(*) FROM {t}")
                counts[t] = r[0][0]
            except Exception:  # noqa: BLE001
                counts[t] = None
        out["row_counts"] = counts

        t = current_table()
        _, ev = query(f"""
            SELECT MIN(substr({q('time')}, 1, 10)) AS first_event,
                   MAX(substr({q('time')}, 1, 10)) AS last_event,
                   MIN({q('time')}) AS first_time,
                   MAX({q('time')}) AS last_time
            FROM {t} WHERE is_parsed AND {q('time')} IS NOT NULL
        """)
        out["event_period"] = jsonify_rows([dict(zip(
            ["first_event", "last_event", "first_time", "last_time"], ev[0]))])[0] if ev else {}
        _, kg = query(f"""
            SELECT MIN(kafka_timestamp) AS first_ingest,
                   MAX(kafka_timestamp) AS last_ingest
            FROM {t}
        """)
        out["ingest_window"] = jsonify_rows([dict(zip(
            ["first_ingest", "last_ingest"], kg[0]))])[0] if kg else {}
        return out

    return _json_cached(("resp:meta", current_table()), 300, _compute)


@app.route("/api/overview")
def api_overview():
    """KPIs sous les filtres globaux courants."""
    def _compute():
        t = current_table()
        where, meta = build_where()
        _, rows = query(f"""
            SELECT COUNT(*) AS total,
                   SUM(CASE WHEN is_parsed THEN 1 ELSE 0 END) AS parsed,
                   SUM(CASE WHEN NOT is_parsed THEN 1 ELSE 0 END) AS parse_errors,
                   COUNT(DISTINCT node) AS nodes,
                   COUNT(DISTINCT component) AS components,
                   COUNT(DISTINCT NULLIF(label, '-')) AS alert_labels,
                   MIN(substr({q('time')}, 1, 10)) AS first_event,
                   MAX(substr({q('time')}, 1, 10)) AS last_event
            FROM {t} WHERE {where}
        """)
        r = rows_to_dicts(["total", "parsed", "parse_errors", "nodes",
                           "components", "alert_labels", "first_event",
                           "last_event"], rows)[0] if rows else {}
        total = r.get("total") or 0
        # 3 decimals: 100012/100014 = 99.998 % must not display as 100 %
        r["parse_rate"] = round(100.0 * (r.get("parsed") or 0) / total, 3) if total else 0.0
        r["filters"] = meta
        return r

    return _json_cached(("resp:overview", request.query_string.decode()), 60, _compute)


@app.route("/api/severity")
def api_severity():
    def _compute():
        t = current_table()
        where, _ = build_where()
        _, rows = query(f"""
            SELECT COALESCE({q('level')}, '<non parsé>') AS lvl, COUNT(*) AS cnt
            FROM {t} WHERE {where}
            GROUP BY {q('level')} ORDER BY cnt DESC
        """)
        return [{"level": lv, "count": c} for lv, c in rows]
    return _json_cached(("resp:severity", request.query_string.decode()), 60, _compute)


@app.route("/api/volume")
def api_volume():
    """Série temporelle sur le temps ÉVÉNEMENT (champ time), pas kafka_timestamp."""
    def _compute():
        t = current_table()
        where, _ = build_where()
        interval = request.args.get("interval", "day")
        if interval == "hour":
            bucket = (f"concat(substr({q('time')}, 1, 10), ' ', "
                      f"substr({q('time')}, 12, 2), ':00')")
        else:
            bucket = f"substr({q('time')}, 1, 10)"
        _, rows = query(f"""
            SELECT {bucket} AS bucket, COUNT(*) AS cnt
            FROM {t} WHERE {where}
            GROUP BY {bucket} ORDER BY bucket
        """)
        return [{"bucket": b, "count": c} for b, c in rows]
    return _json_cached(("resp:volume", request.query_string.decode()), 60, _compute)


def _breakdown(colname, limit=15, other=False):
    def _compute():
        t = current_table()
        where, _ = build_where()
        c = q(colname)
        if other:
            _, total_r = query(f"SELECT COUNT(*) FROM {t} WHERE {where}")
            _, rows = query(f"""
                SELECT {c} AS v, COUNT(*) AS cnt FROM {t} WHERE {where}
                GROUP BY {c} ORDER BY cnt DESC LIMIT {limit}
            """)
            top = sum(c2 for _, c2 in rows)
            total = total_r[0][0] if total_r else 0
            rest = total - top
            data = [{"name": (v if v is not None else "<null>"), "count": n}
                    for v, n in rows]
            if rest > 0:
                data.append({"name": "Autres", "count": rest})
            return data
        _, rows = query(f"""
            SELECT COALESCE({c}, '<null>') AS v, COUNT(*) AS cnt
            FROM {t} WHERE {where}
            GROUP BY {c} ORDER BY cnt DESC LIMIT {limit}
        """)
        return [{"name": v, "count": c2} for v, c2 in rows]

    key = ("resp:breakdown", colname, str(limit), str(other),
           request.query_string.decode())
    return _json_cached(key, 60, _compute)


@app.route("/api/components")
def api_components():
    return _breakdown("component", 10)


@app.route("/api/nodes")
def api_nodes():
    return _breakdown("node", 15, other=True)


@app.route("/api/types")
def api_types():
    return _breakdown("type", 10)


@app.route("/api/labels")
def api_labels():
    """Répartition des étiquettes ; « - » affiché comme non étiqueté (pas une erreur)."""
    def _compute():
        t = current_table()
        where, _ = build_where()
        case_expr = ("CASE WHEN label IS NULL THEN '<non parsé>' "
                     "WHEN label = '-' THEN '<non étiqueté>' ELSE label END")
        _, rows = query(f"""
            SELECT {case_expr} AS v, COUNT(*) AS cnt
            FROM {t} WHERE {where}
            GROUP BY {case_expr}
            ORDER BY cnt DESC LIMIT 20
        """)
        data = [{"name": v, "count": c} for v, c in rows]
        # keep the tail visible instead of silently dropping categories
        _, tot = query(f"SELECT COUNT(*) FROM {t} WHERE {where}")
        rest = (tot[0][0] if tot else 0) - sum(d["count"] for d in data)
        if rest > 0:
            data.append({"name": "Autres", "count": rest})
        return data
    return _json_cached(("resp:labels", request.query_string.decode()), 60, _compute)


@app.route("/api/logs")
def api_logs():
    t = current_table()
    where, _ = build_where()
    page = max(1, int(request.args.get("page", 1)))
    size = min(200, max(10, int(request.args.get("size", 50))))
    sort = request.args.get("sort", "time")
    direction = "DESC" if request.args.get("dir", "desc").lower() != "asc" else "ASC"
    sort_col = {"time": q("time"), "kafka_timestamp": "kafka_timestamp",
                "level": q("level"), "component": "component",
                "node": "node", "label": "label"}.get(sort, q("time"))

    _, cnt_rows = query(f"SELECT COUNT(*) FROM {t} WHERE {where}")
    total = cnt_rows[0][0] if cnt_rows else 0
    _, rows = query(f"""
        SELECT log_id, raw_log, kafka_timestamp, is_parsed, label,
               {q('timestamp')} AS epoch, {q('date')} AS dt,
               node, {q('time')} AS tm, node_repeat, {q('type')} AS typ,
               component, {q('level')} AS lvl, content
        FROM {t} WHERE {where}
        ORDER BY {sort_col} {direction} NULLS LAST, log_id
        LIMIT {size} OFFSET {(page - 1) * size}
    """)
    cols = ["log_id", "raw_log", "kafka_timestamp", "is_parsed", "label",
            "epoch", "date", "node", "time", "node_repeat", "type",
            "component", "level", "content"]
    records = jsonify_rows([dict(zip(cols, r)) for r in rows])
    return jsonify({"total": total, "page": page, "size": size,
                    "pages": max(1, (total + size - 1) // size),
                    "sort": sort, "dir": direction.lower(),
                    "records": records})


QUALITY_COLS = ["log_id", "raw_log", "kafka_timestamp", "is_parsed", "label",
                "timestamp", "date", "node", "time", "node_repeat", "type",
                "component", "level", "content"]


def quality_metrics(t, where):
    """Agrégats de qualité pour un périmètre WHERE donné.

    Retourne total, parsed, parse_errors, parse_rate, null_counts,
    invalid_dates, invalid_times — tout est calculé dans Impala.
    """
    null_sums = ", ".join(
        f"COALESCE(SUM(CASE WHEN {q(c)} IS NULL THEN 1 ELSE 0 END),0) AS n{i}"
        for i, c in enumerate(QUALITY_COLS))
    _, rows = query(f"""
        SELECT COUNT(*) AS total,
               COALESCE(SUM(CASE WHEN is_parsed THEN 1 ELSE 0 END),0) AS parsed,
               {null_sums}
        FROM {t} WHERE {where}
    """)
    row = rows[0] if rows else (0,) + (0,) * (2 + len(QUALITY_COLS))
    total, parsed = row[0] or 0, row[1] or 0
    null_counts = {c: (row[2 + i] or 0) for i, c in enumerate(QUALITY_COLS)}

    _, r = query(f"""
        SELECT COUNT(*) FROM {t}
        WHERE {where} AND is_parsed AND ({q('date')} IS NULL
           OR LENGTH({q('date')}) <> 10
           OR SUBSTR({q('date')}, 5, 1) <> '.'
           OR SUBSTR({q('date')}, 8, 1) <> '.')
    """)
    invalid_dates = r[0][0] if r else 0

    _, r = query(f"""
        SELECT COUNT(*) FROM {t}
        WHERE {where} AND is_parsed AND ({q('time')} IS NULL OR LENGTH({q('time')}) < 19)
    """)
    invalid_times = r[0][0] if r else 0

    return {
        "total": total,
        "parsed": parsed,
        "parse_errors": total - parsed,
        # 3 decimals: 100012/100014 = 99.998 % must not display as 100 %
        "parse_rate": round(100.0 * parsed / total, 3) if total else 0.0,
        "null_counts": null_counts,
        "invalid_dates": invalid_dates,
        "invalid_times": invalid_times,
    }


@app.route("/api/quality")
def api_quality():
    """Qualité à deux périmètres explicites : source complète vs filtres actifs."""
    def _compute():
        t = current_table()
        where, meta = build_where()

        source = quality_metrics(t, "1=1")
        filtered = quality_metrics(t, where) if meta else source

        # échantillon de lignes non parsées (périmètre filtré)
        _, sample = query(f"""
            SELECT log_id, SUBSTR(raw_log, 1, 140) AS raw_log
            FROM {t} WHERE {where} AND NOT is_parsed
            ORDER BY kafka_timestamp DESC LIMIT 8
        """)

        # schéma
        _, schema = query(f"DESCRIBE {t}")

        return {
            "table": t,
            "table_description": ALLOWED_TABLES.get(t, ""),
            "filters_active": bool(meta),
            "filter_meta": meta,
            "source": source,
            "filtered": filtered,
            "unparsed_samples": jsonify_rows([dict(zip(["log_id", "raw_log"], row))
                                              for row in sample]),
            "schema": [{"column": c, "type": ty} for c, ty, *_ in schema],
        }

    return _json_cached(("resp:quality", request.query_string.decode()), 60, _compute)


@app.route("/api/filter-options")
def api_filter_options():
    """Valeurs distinctes pour les listes de filtres (non filtré)."""
    def _compute():
        t = current_table()
        out = {}
        for col in ("level", "component", "node", "type", "label"):
            cq = q(col)
            _, rows = query(f"""
                SELECT DISTINCT {cq} FROM {t}
                WHERE {cq} IS NOT NULL ORDER BY {cq} LIMIT 200
            """)
            out[col] = [r[0] for r in rows]
        return out
    return _json_cached(("resp:filter-options", current_table()), 300, _compute)


_assistant_mod = None


def _get_assistant():
    global _assistant_mod
    if _assistant_mod is None:
        import sys
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        sys.path.insert(0, os.path.join(root, "ml", "assistant"))
        import assistant as _assistant_mod_impl
        _assistant_mod = _assistant_mod_impl
    return _assistant_mod


@app.route("/api/assistant", methods=["POST"])
def api_assistant():
    """Assistant de questions sur les logs (retrieval + SQL valide)."""
    data = request.get_json(silent=True) or {}
    question = (data.get("question") or "").strip()
    if not question:
        return jsonify({"error": "question requise"}), 400
    try:
        mod = _get_assistant()
        return jsonify(mod.ask(question))
    except Exception as e:
        return jsonify({"error": str(e), "question": question}), 500


# ------------------------------------------------------------- IA views

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _ia_alert_source(fatal_part, is_anomaly):
    """Origine de l'alerte : règle FATAL, IF seule, ou les deux."""
    fatal = bool(fatal_part and fatal_part > 0)
    iff = bool(is_anomaly)
    if fatal and iff:
        return "both"
    if fatal:
        return "fatal"
    if iff:
        return "if"
    return "none"


@app.route("/api/ia/anomalies")
def api_ia_anomalies():
    """anomaly_score par minute active + type d'alerte, filtre dates."""
    def _compute():
        where = ["1=1"]
        d_from = request.args.get("from", "").strip()
        d_to = request.args.get("to", "").strip()
        if re.match(r"^\d{4}-\d{2}-\d{2}$", d_from):
            where.append(f"window_start >= '{d_from} 00:00:00'")
        if re.match(r"^\d{4}-\d{2}-\d{2}$", d_to):
            where.append(f"window_start < '{d_to} 23:59:59'")
        _, rows = query(
            "SELECT window_start, total, fatal_part, error_part, "
            "anomaly_score, is_anomaly, has_label_event "
            "FROM bgl.anomaly_scores WHERE " + " AND ".join(where) +
            " ORDER BY window_start")
        pts = []
        for r in rows:
            ws, total, fp, ep, score, is_anom, hl = r
            pts.append({
                "t": ws.isoformat() if hasattr(ws, "isoformat") else str(ws),
                "total": total,
                "fatal_part": fp,
                "error_part": ep,
                "score": score,
                "alert": _ia_alert_source(fp, is_anom),
                "has_label": bool(hl),
            })
        return {"points": pts, "count": len(pts)}
    return _json_cached(("resp:ia-anomalies",
                         request.query_string.decode()), 120, _compute)


@app.route("/api/ia/minute")
def api_ia_minute():
    """Détail d'une minute + top 5 templates (minute_templates)."""
    ts = request.args.get("ts", "").strip()
    if not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", ts):
        return jsonify({"error": "paramètre ts invalide"}), 400
    ts_sql = ts.replace("T", " ")[:19]
    _, rows = query(
        "SELECT window_start, total, fatal_part, error_part, "
        "anomaly_score, is_anomaly, has_label_event, split "
        "FROM bgl.anomaly_scores WHERE window_start = "
        f"'{ts_sql}' LIMIT 1")
    if not rows:
        return jsonify({"error": "minute introuvable"}), 404
    ws, total, fp, ep, score, is_anom, hl, split = rows[0]
    templates = []
    try:
        _, trows = query(
            "SELECT lt.template, lt.component, mt.cnt, "
            "tc.family_name, tc.cluster_id "
            "FROM bgl.minute_templates mt "
            "JOIN bgl.log_templates lt ON mt.template_id = lt.template_id "
            "LEFT JOIN bgl.template_clusters tc "
            "  ON mt.template_id = tc.template_id "
            f"WHERE mt.window_start = '{ts_sql}' "
            "ORDER BY mt.cnt DESC LIMIT 5")
        templates = [
            {"template": t, "component": c, "cnt": n,
             "family": fam, "cluster_id": cid}
            for t, c, n, fam, cid in trows
        ]
    except Exception:
        templates = []
    return jsonify({
        "window_start": ws.isoformat() if hasattr(ws, "isoformat")
        else str(ws),
        "total": total, "fatal_part": fp, "error_part": ep,
        "anomaly_score": score, "is_anomaly": bool(is_anom),
        "has_label_event": bool(hl), "split": split,
        "alert": _ia_alert_source(fp, is_anom),
        "top_templates": templates,
    })


@app.route("/api/ia/incidents")
def api_ia_incidents():
    """Alertes regroupées : minutes consécutives, écart ≤ 2 min."""
    def _compute():
        _, rows = query(
            "SELECT window_start, total, fatal_part, anomaly_score, "
            "is_anomaly FROM bgl.anomaly_scores "
            "WHERE fatal_part > 0 OR is_anomaly "
            "ORDER BY window_start")
        alerts = []
        for ws, total, fp, score, is_anom in rows:
            alerts.append({
                "t": ws, "total": total or 0,
                "fatal": bool(fp and fp > 0),
                "if": bool(is_anom),
            })
        # regroupement : écart ≤ 120 s entre window_start
        incidents = []
        cur = None
        for a in alerts:
            if cur is None or (a["t"] - cur["last"]).total_seconds() > 120:
                if cur:
                    incidents.append(cur)
                cur = {"start": a["t"], "last": a["t"],
                       "minutes": [a]}
            else:
                cur["minutes"].append(a)
                cur["last"] = a["t"]
        if cur:
            incidents.append(cur)

        # famille dominante par incident via minute_templates
        fam_rows = []
        try:
            _, fam_rows = query(
                "SELECT mt.window_start, tc.family_name, "
                "SUM(mt.cnt) AS n "
                "FROM bgl.minute_templates mt "
                "JOIN bgl.template_clusters tc "
                "  ON mt.template_id = tc.template_id "
                "WHERE mt.window_start IN ("
                "  SELECT window_start FROM bgl.anomaly_scores "
                "  WHERE fatal_part > 0 OR is_anomaly) "
                "GROUP BY mt.window_start, tc.family_name")
        except Exception:
            fam_rows = []
        fam_by_minute = {}
        for ws, fam, n in fam_rows:
            fam_by_minute.setdefault(ws, []).append((fam or "?", n or 0))

        out = []
        for inc in incidents:
            mins = inc["minutes"]
            n = len(mins)
            tot = sum(m["total"] for m in mins)
            has_fatal = any(m["fatal"] for m in mins)
            has_if = any(m["if"] for m in mins)
            src = ("both" if has_fatal and has_if else
                   "fatal" if has_fatal else "if")
            # famille dominante = argmax des volumes sur les minutes
            fam_vol = {}
            for m in mins:
                for fam, cnt in fam_by_minute.get(m["t"], []):
                    fam_vol[fam] = fam_vol.get(fam, 0) + cnt
            dom_fam = (max(fam_vol.items(), key=lambda kv: kv[1])[0]
                       if fam_vol else None)
            out.append({
                "start": inc["start"].isoformat()
                if hasattr(inc["start"], "isoformat")
                else str(inc["start"]),
                "end": inc["last"].isoformat()
                if hasattr(inc["last"], "isoformat") else str(inc["last"]),
                "minutes": n,
                "total_lines": tot,
                "source": src,
                "dominant_family": dom_fam,
            })
        out.sort(key=lambda x: x["start"])
        return {"incidents": out, "count": len(out)}
    return _json_cached(("resp:ia-incidents",
                         request.query_string.decode()), 300, _compute)


@app.route("/api/ia/families")
def api_ia_families():
    """Hiérarchie familles → clusters → templates (recherche côté client)."""
    def _compute():
        _, rows = query(
            "SELECT tc.family_id, tc.family_name, tc.family_label, "
            "tc.cluster_id, tc.top_terms, lt.template_id, lt.template, "
            "lt.component, lt.cnt, lt.labeled_cnt, lt.top_label "
            "FROM bgl.template_clusters tc "
            "JOIN bgl.log_templates lt ON tc.template_id = lt.template_id "
            "ORDER BY tc.family_id, tc.cluster_id, lt.cnt DESC")
        fams = {}
        for (fid, fname, flabel, cid, tterms, tid, tpl, comp, cnt, lc,
             tl) in rows:
            f = fams.setdefault(fid, {
                "family_id": fid,
                "family_name": fname or flabel or f"famille {fid}",
                "family_label": flabel,
                "clusters": {},
            })
            c = f["clusters"].setdefault(cid, {
                "cluster_id": cid, "top_terms": tterms, "templates": [],
            })
            c["templates"].append({
                "template_id": tid, "template": tpl, "component": comp,
                "cnt": cnt, "labeled_cnt": lc, "top_label": tl,
            })
        out = []
        for f in fams.values():
            cl = sorted(f["clusters"].values(),
                        key=lambda c: -sum(t["cnt"] or 0
                                           for t in c["templates"]))
            f["clusters"] = cl
            f["n_templates"] = sum(len(c["templates"]) for c in cl)
            f["total_cnt"] = sum(t["cnt"] or 0 for c in cl
                                 for t in c["templates"])
            out.append(f)
        out.sort(key=lambda f: -f["total_cnt"])
        return {"families": out}
    return _json_cached(("resp:ia-families",
                         request.query_string.decode()), 300, _compute)


@app.route("/api/ia/eval")
def api_ia_eval():
    """Métriques réelles lues depuis les metrics.json du dépôt."""
    files = {
        "anomaly": "ml/anomaly/metrics.json",
        "clustering": "ml/clustering/metrics.json",
        "families": "ml/clustering/families_metrics.json",
        "assistant_eval": "ml/assistant/eval_results.json",
        "assistant_holdout": "ml/assistant/eval_holdout_results.json",
    }
    out = {}
    for key, rel in files.items():
        path = os.path.join(REPO_ROOT, rel)
        if os.path.exists(path):
            try:
                with open(path, encoding="utf-8") as f:
                    out[key] = json.load(f)
            except Exception:
                out[key] = None
        else:
            out[key] = None
    return jsonify(out)


@app.route("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=False)
