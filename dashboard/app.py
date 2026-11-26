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
    "bgl.logs_full_partitioned": "Dataset complet — instantané partitionné par pdate (216 partitions)",
}
DEFAULT_TABLE = "bgl.logs_full"
PARTITIONED_TABLES = {"bgl.logs_full_partitioned"}   # colonne de partition pdate

# Référentiel des niveaux de sévérité BGL (format LogHub). Une valeur hors de
# cette liste signale une ligne dont les champs sont décalés.
BGL_LEVELS = ("INFO", "WARNING", "SEVERE", "ERROR", "FATAL", "FAILURE")

# Une ligne non parsée qui a l'en-tête BGL complet (label, epoch, date, nœud,
# temps, nœud, type, composant, niveau) mais pas de message : le parseur
# exige 10 champs avec un contenu non vide.
EMPTY_MESSAGE_RE = ("^[^ ]+ [0-9]+ [0-9]{4}[.][0-9]{2}[.][0-9]{2} "
                    "[^ ]+ [^ ]+ [^ ]+ [^ ]+ [^ ]+ [^ ]+ *$")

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

# Retry policy: memory-reservation failures only (Impala releases memory of
# the previous query a few seconds later), two extra attempts, 1.5 s then 3 s.
_IMPALA_MAX_ATTEMPTS = 3
_IMPALA_RETRY_DELAY = 1.5


def _is_memory_error(exc):
    msg = str(exc).lower()
    return "memory" in msg or "reserv" in msg


def query(sql):
    """Run a read-only statement and return (columns, rows).

    execute() and fetchall() are serialized through _impala_lock; the
    connection is always closed, even on error. Memory-reservation
    OperationalErrors are retried twice (after 1.5 s, then 3 s) — every other error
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
                time.sleep(_IMPALA_RETRY_DELAY * (attempt + 1))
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
        v = request.args.get(col, "").strip()[:200]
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
    # Sur la table partitionnée, la borne est aussi posée sur pdate (égal à
    # date pour toutes les lignes parsées) : Impala ne lit que les
    # partitions concernées, le résultat est identique.
    partitioned = current_table() in PARTITIONED_TABLES
    if re.match(r"^\d{4}\.\d{2}\.\d{2}$", date_from):
        clauses.append(f"{q('date')} >= {esc(date_from)}")
        if partitioned:
            clauses.append(f"pdate >= {esc(date_from)}")
        meta["from"] = date_from
    if re.match(r"^\d{4}\.\d{2}\.\d{2}$", date_to):
        clauses.append(f"{q('date')} <= {esc(date_to)}")
        if partitioned:
            clauses.append(f"pdate <= {esc(date_to)}")
        meta["to"] = date_to

    # Fenêtre epoch [efrom, eto[ en secondes : exploration d'une minute ou
    # d'un incident signalé par l'IA. Les fenêtres IA (log_windows,
    # anomaly_scores) sont calculées sur l'epoch BGL, donc en UTC, alors que
    # le champ time est l'heure locale du log (UTC-7 / UTC-8).
    efrom = request.args.get("efrom", "").strip()
    eto = request.args.get("eto", "").strip()
    if efrom.isdigit() and eto.isdigit() and int(efrom) < int(eto):
        ef, et = int(efrom), int(eto)
        clauses.append(f"CAST({q('timestamp')} AS BIGINT) >= {ef}")
        clauses.append(f"CAST({q('timestamp')} AS BIGINT) < {et}")
        meta["efrom"], meta["eto"] = ef, et
        if partitioned:
            # date locale = date UTC ou veille : on borne les partitions
            lo = datetime.fromtimestamp(ef, tz=timezone.utc) - timedelta(days=1)
            hi = datetime.fromtimestamp(et, tz=timezone.utc)
            clauses.append(f"pdate >= {esc(lo.strftime('%Y.%m.%d'))}")
            clauses.append(f"pdate <= {esc(hi.strftime('%Y.%m.%d'))}")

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
        levels_sql = ", ".join(esc(v) for v in BGL_LEVELS)
        # Comptes, période et qualité : une requête sans COUNT(DISTINCT)
        # (réservation ~16 Mo).
        cols = ["total", "parsed", "parse_errors", "first_event",
                "last_event", "unparsed_empty_message",
                "parsed_shifted_fields", "alert_lines"]
        _, rows = query(f"""
            SELECT COUNT(*),
                   SUM(CASE WHEN is_parsed THEN 1 ELSE 0 END),
                   SUM(CASE WHEN NOT is_parsed THEN 1 ELSE 0 END),
                   MIN(substr({q('time')}, 1, 10)),
                   MAX(substr({q('time')}, 1, 10)),
                   SUM(CASE WHEN NOT is_parsed
                             AND regexp_like(raw_log, {esc(EMPTY_MESSAGE_RE)})
                            THEN 1 ELSE 0 END),
                   SUM(CASE WHEN is_parsed AND {q('level')} NOT IN ({levels_sql})
                            THEN 1 ELSE 0 END),
                   SUM(CASE WHEN label <> '-' THEN 1 ELSE 0 END)
            FROM {t} WHERE {where}
        """)
        r = rows_to_dicts(cols, rows)[0] if rows else {}
        for k in ("total", "parsed", "parse_errors", "unparsed_empty_message",
                  "parsed_shifted_fields", "alert_lines"):
            r[k] = r.get(k) or 0
        # Un COUNT(DISTINCT) par requête : les trois ensemble demandent une
        # réservation de ~328 Mo, au-delà de la mémoire libre du démon Impala
        # (mem_limit 1,5 Go) ; séparés, 144 Mo au plus. Valeurs exactes.
        for key, expr in (("nodes", "node"), ("components", "component"),
                          ("alert_labels", "NULLIF(label, '-')")):
            _, dr = query(f"SELECT COUNT(DISTINCT {expr}) FROM {t} WHERE {where}")
            r[key] = dr[0][0] if dr else None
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
        if request.args.get("by") == "level":
            # comparaison des tendances par niveau (lignes parsées)
            _, rows = query(f"""
                SELECT {bucket} AS bucket, {q('level')} AS lvl, COUNT(*) AS cnt
                FROM {t} WHERE {where} AND is_parsed
                GROUP BY {bucket}, {q('level')} ORDER BY bucket
            """)
            return [{"bucket": b, "level": lv, "count": c}
                    for b, lv, c in rows]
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
    page = max(1, request.args.get("page", 1, type=int) or 1)
    size = min(200, max(10, request.args.get("size", 50, type=int) or 50))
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

        # catégories de lignes non parsées et de valeurs hors référentiel
        levels_sql = ", ".join(esc(v) for v in BGL_LEVELS)
        _, cat = query(f"""
            SELECT
              SUM(CASE WHEN NOT is_parsed
                        AND regexp_like(raw_log, {esc(EMPTY_MESSAGE_RE)})
                       THEN 1 ELSE 0 END) AS empty_message,
              SUM(CASE WHEN NOT is_parsed THEN 1 ELSE 0 END) AS unparsed,
              SUM(CASE WHEN is_parsed AND {q('level')} NOT IN ({levels_sql})
                       THEN 1 ELSE 0 END) AS shifted
            FROM {t} WHERE {where}
        """)
        empty_msg, unparsed, shifted = (cat[0] if cat else (0, 0, 0))
        _, shifted_vals = query(f"""
            SELECT {q('level')} AS lvl, COUNT(*) AS cnt FROM {t}
            WHERE {where} AND is_parsed AND {q('level')} NOT IN ({levels_sql})
            GROUP BY {q('level')} ORDER BY cnt DESC LIMIT 10
        """)
        categories = {
            "unparsed_empty_message": empty_msg or 0,
            "unparsed_other": (unparsed or 0) - (empty_msg or 0),
            "parsed_shifted_fields": shifted or 0,
            "shifted_level_values": [{"value": v, "count": n}
                                     for v, n in shifted_vals],
            "reference_levels": list(BGL_LEVELS),
        }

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
            "categories": categories,
            "schema": [{"column": c, "type": ty} for c, ty, *_ in schema],
        }

    return _json_cached(("resp:quality", request.query_string.decode()), 60, _compute)


@app.route("/api/filter-options")
def api_filter_options():
    """Valeurs distinctes pour les listes de filtres (non filtré)."""
    def _compute():
        t = current_table()
        out = {}
        # node : 69 252 valeurs, saisi en texte libre côté interface
        for col in ("level", "component", "type", "label"):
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

# Store IA en memoire : charge au demarrage (thread de fond), puis toutes
# les _IA_RELOAD_SECONDS secondes, ou via POST /api/ia/reload. Les routes
# /api/ia/* lisent uniquement ce store (aucune requete Impala par clic).
# Le store est reconstruit hors verrou puis remplace d'un bloc : les
# lecteurs voient toujours une version complete ; si un rechargement
# echoue (table en cours de reconstruction par le DAG), l'ancienne
# version reste servie.
_IA_RELOAD_SECONDS = int(os.environ.get("IA_RELOAD_SECONDS", "600"))
_ia = {"loaded_at": None, "load_seconds": None, "last_error": None}
_ia_load_lock = threading.Lock()   # un seul chargement a la fois

_IA_ALERT_RANK = {"none": 0, "if": 1, "fatal": 2, "both": 3}


def _ia_alert_source(fatal_part, is_anomaly):
    """Origine de l'alerte : regle FATAL, IF seule, ou les deux."""
    fatal = bool(fatal_part and fatal_part > 0)
    iff = bool(is_anomaly)
    if fatal and iff:
        return "both"
    if fatal:
        return "fatal"
    if iff:
        return "if"
    return "none"


def _iso(ws):
    return ws.isoformat() if hasattr(ws, "isoformat") else str(ws)


def _ia_threshold():
    """Seuil IF lu dans ml/anomaly/metrics.json (aucun chiffre en dur)."""
    mp = os.path.join(REPO_ROOT, "ml", "anomaly", "metrics.json")
    try:
        with open(mp, encoding="utf-8") as fh:
            return json.load(fh).get("config", {}).get("threshold")
    except (OSError, ValueError):
        return None


def _ia_build():
    """Lit les 4 tables IA (une requete chacune) et calcule les vues."""
    t0 = time.time()
    _, rows = query(
        "SELECT window_start, total, fatal_part, error_part, "
        "anomaly_score, is_anomaly, has_label_event, split "
        "FROM bgl.anomaly_scores ORDER BY window_start")
    anomalies = []
    for ws, total, fp, ep, score, is_anom, hl, split in rows:
        ts = _iso(ws)
        anomalies.append({
            "t": ts, "total": total or 0, "fatal_part": fp,
            "error_part": ep, "score": score,
            "alert": _ia_alert_source(fp, is_anom),
            "has_label": bool(hl), "split": split,
        })

    _, mrows = query(
        "SELECT window_start, template_id, cnt "
        "FROM bgl.minute_templates ORDER BY window_start, cnt DESC")
    mt_by_min = {}
    for ws, tid, cnt in mrows:
        mt_by_min.setdefault(_iso(ws), []).append((cnt or 0, tid))

    _, trows = query(
        "SELECT template_id, template, component, cnt, labeled_cnt, "
        "top_label FROM bgl.log_templates")
    tpl_info = {
        tid: {"template_id": tid, "template": tpl, "component": comp,
              "cnt": cnt, "labeled_cnt": lc, "top_label": tl}
        for tid, tpl, comp, cnt, lc, tl in trows
    }

    _, crows = query(
        "SELECT template_id, family_id, family_name, family_label, "
        "cluster_id, top_terms FROM bgl.template_clusters")
    tpl_fam = {
        tid: {"family_id": fid, "family_name": fname or flabel,
              "family_label": flabel, "cluster_id": cid,
              "top_terms": tterms}
        for tid, fid, fname, flabel, cid, tterms in crows
    }

    # detail minute (top 5) ; volume par famille sur toutes les lignes
    minute_detail, fam_vol_by_min = {}, {}
    for ts, lst in mt_by_min.items():
        fv = {}
        for cnt, tid in lst:
            fn = (tpl_fam.get(tid) or {}).get("family_name") or "?"
            fv[fn] = fv.get(fn, 0) + cnt
        fam_vol_by_min[ts] = fv
        minute_detail[ts] = [
            {"template": tpl_info.get(tid, {}).get("template"),
             "component": tpl_info.get(tid, {}).get("component"),
             "cnt": cnt,
             "family": tpl_fam.get(tid, {}).get("family_name"),
             "cluster_id": tpl_fam.get(tid, {}).get("cluster_id")}
            for cnt, tid in lst[:5]
        ]

    # agregat journalier
    minutes_by_day, daily_map = {}, {}
    for a in anomalies:
        day = a["t"][:10]
        minutes_by_day.setdefault(day, []).append(a)
        d = daily_map.get(day)
        if d is None:
            d = daily_map[day] = {"d": day, "max_score": 0.0,
                                  "alert": "none", "minutes": 0,
                                  "alert_minutes": 0, "lines": 0}
        d["minutes"] += 1
        d["lines"] += a["total"]
        d["max_score"] = max(d["max_score"], a["score"] or 0)
        if a["alert"] != "none":
            d["alert_minutes"] += 1
        # couleur du jour : FATAL et IF sur des minutes differentes
        # comptent aussi comme « les deux »
        if a["alert"] != "none" and a["alert"] != d["alert"]:
            if d["alert"] == "none":
                d["alert"] = a["alert"]
            else:
                d["alert"] = "both"
    daily = sorted(daily_map.values(), key=lambda x: x["d"])

    # incidents : minutes d'alerte separees de 120 s au plus
    incidents, cur, prev_ts = [], None, None
    for a in anomalies:
        if a["alert"] == "none":
            continue
        ws = datetime.fromisoformat(a["t"])
        if cur is None or (ws - prev_ts).total_seconds() > 120:
            if cur:
                incidents.append(cur)
            cur = {"start": a["t"], "last": a["t"], "minutes": [a]}
        else:
            cur["minutes"].append(a)
            cur["last"] = a["t"]
        prev_ts = ws
    if cur:
        incidents.append(cur)
    out_inc = []
    for inc in incidents:
        mins = inc["minutes"]
        has_fatal = any(m["alert"] in ("fatal", "both") for m in mins)
        has_if = any(m["alert"] in ("if", "both") for m in mins)
        fam_vol = {}
        for m in mins:
            for fn, cnt in fam_vol_by_min.get(m["t"], {}).items():
                fam_vol[fn] = fam_vol.get(fn, 0) + cnt
        out_inc.append({
            "start": inc["start"], "end": inc["last"],
            "minutes": len(mins),
            "total_lines": sum(m["total"] for m in mins),
            "source": ("both" if has_fatal and has_if else
                       "fatal" if has_fatal else "if"),
            "dominant_family": (max(fam_vol.items(),
                                    key=lambda kv: kv[1])[0]
                                if fam_vol else None),
        })

    # hierarchie familles -> clusters -> templates
    fams = {}
    for tid, info in tpl_info.items():
        fm = tpl_fam.get(tid)
        if not fm:
            continue
        fid = fm["family_id"]
        f = fams.setdefault(fid, {
            "family_id": fid,
            "family_name": fm["family_name"] or f"famille {fid}",
            "family_label": fm["family_label"], "clusters": {},
        })
        c = f["clusters"].setdefault(fm["cluster_id"], {
            "cluster_id": fm["cluster_id"],
            "top_terms": fm["top_terms"], "templates": [],
        })
        c["templates"].append({k: info[k] for k in (
            "template_id", "template", "component", "cnt",
            "labeled_cnt", "top_label")})
    fam_out = []
    for f in fams.values():
        for c in f["clusters"].values():
            c["templates"].sort(key=lambda t: -(t["cnt"] or 0))
        cl = sorted(f["clusters"].values(),
                    key=lambda c: -sum(t["cnt"] or 0
                                       for t in c["templates"]))
        f["clusters"] = cl
        f["n_templates"] = sum(len(c["templates"]) for c in cl)
        f["total_cnt"] = sum(t["cnt"] or 0 for c in cl
                             for t in c["templates"])
        fam_out.append(f)
    fam_out.sort(key=lambda f: -f["total_cnt"])

    secs = time.time() - t0
    store = {
        "loaded_at": datetime.now(timezone.utc).isoformat(),
        "load_seconds": round(secs, 2),
        "last_error": None,
        "threshold": _ia_threshold(),
        "anomalies": anomalies,
        "minutes_by_day": minutes_by_day,
        "minute_index": {a["t"][:19]: a for a in anomalies},
        "daily": daily,
        "minute_detail": minute_detail,
        "families": fam_out,
        "incidents": out_inc,
        "counts": {"anomaly_scores": len(anomalies),
                   "minute_templates": len(mrows),
                   "log_templates": len(tpl_info),
                   "template_clusters": len(tpl_fam)},
    }
    print(f"[ia] store charge : {store['counts']}, {len(fam_out)} "
          f"familles, {len(out_inc)} incidents ({secs:.1f}s)", flush=True)
    return store


def _ia_reload():
    """Reconstruit le store ; garde l'ancien en cas d'echec."""
    global _ia
    with _ia_load_lock:
        try:
            _ia = _ia_build()
        except Exception as e:  # Impala indisponible, table recreee...
            _ia = dict(_ia, last_error=str(e))
            print(f"[ia] chargement echoue : {e}", flush=True)
            raise


def _ia_store():
    """Store courant ; premier appel bloquant si rien n'est charge."""
    store = _ia
    if store["loaded_at"] is None:
        with _ia_load_lock:
            store = _ia
        if store["loaded_at"] is None:
            _ia_reload()
            store = _ia
    return store


def _ia_refresh_loop():
    while True:
        try:
            _ia_reload()
        except Exception:
            pass
        time.sleep(_IA_RELOAD_SECONDS)


def _ia_start_background():
    if os.environ.get("IA_PRELOAD", "1") != "0":
        threading.Thread(target=_ia_refresh_loop, daemon=True,
                         name="ia-store").start()


def _ia_point(a):
    return {k: a[k] for k in ("t", "total", "fatal_part", "error_part",
                              "score", "alert", "has_label", "split")}


def _ia_day_arg(name):
    v = request.args.get(name, "").strip()
    return v if re.match(r"^\d{4}-\d{2}-\d{2}$", v) else ""


@app.route("/api/ia/status")
def api_ia_status():
    s = _ia
    return jsonify({k: s.get(k) for k in (
        "loaded_at", "load_seconds", "last_error", "counts")})


@app.route("/api/ia/daily")
def api_ia_daily():
    """Score max par jour, couleur d'alerte du jour, seuil IF."""
    s = _ia_store()
    d_from, d_to = _ia_day_arg("from"), _ia_day_arg("to")
    days = [d for d in s["daily"]
            if (not d_from or d["d"] >= d_from)
            and (not d_to or d["d"] <= d_to)]
    return jsonify({"days": days, "threshold": s["threshold"],
                    "loaded_at": s["loaded_at"]})


@app.route("/api/ia/minutes")
def api_ia_minutes():
    """Minutes actives d'un jour (zoom depuis la vue journaliere)."""
    s = _ia_store()
    day = _ia_day_arg("day")
    if not day:
        return jsonify({"error": "parametre day invalide"}), 400
    pts = [_ia_point(a) for a in s["minutes_by_day"].get(day, [])]
    return jsonify({"day": day, "points": pts, "count": len(pts),
                    "threshold": s["threshold"]})


@app.route("/api/ia/anomalies")
def api_ia_anomalies():
    """Toutes les minutes actives (filtre Du/Au), depuis la memoire."""
    s = _ia_store()
    d_from, d_to = _ia_day_arg("from"), _ia_day_arg("to")
    pts = [_ia_point(a) for a in s["anomalies"]
           if (not d_from or a["t"][:10] >= d_from)
           and (not d_to or a["t"][:10] <= d_to)]
    return jsonify({"points": pts, "count": len(pts)})


@app.route("/api/ia/minute")
def api_ia_minute():
    """Detail d'une minute + top 5 templates."""
    s = _ia_store()
    ts = request.args.get("ts", "").strip()
    if not re.match(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}", ts):
        return jsonify({"error": "parametre ts invalide"}), 400
    key = ts.replace(" ", "T")[:19]
    if len(key) == 16:
        key += ":00"
    a = s["minute_index"].get(key)
    if a is None:
        return jsonify({"error": "minute introuvable"}), 404
    return jsonify({
        "window_start": a["t"], "total": a["total"],
        "fatal_part": a["fatal_part"], "error_part": a["error_part"],
        "anomaly_score": a["score"],
        "is_anomaly": a["alert"] in ("if", "both"),
        "has_label_event": a["has_label"], "split": a["split"],
        "alert": a["alert"], "threshold": s["threshold"],
        "top_templates": s["minute_detail"].get(a["t"], []),
    })


@app.route("/api/ia/incidents")
def api_ia_incidents():
    """Alertes regroupees : minutes consecutives, ecart <= 2 min."""
    s = _ia_store()
    return jsonify({"incidents": s["incidents"],
                    "count": len(s["incidents"])})


@app.route("/api/ia/families")
def api_ia_families():
    """Hierarchie familles -> clusters -> templates."""
    return jsonify({"families": _ia_store()["families"]})


@app.route("/api/ia/reload", methods=["POST"])
def api_ia_reload():
    """Rechargement immediat du store depuis Impala."""
    try:
        _ia_reload()
    except Exception as e:
        return jsonify({"error": str(e)}), 500
    return jsonify({"ok": True, "loaded_at": _ia["loaded_at"],
                    "load_seconds": _ia["load_seconds"],
                    "counts": _ia["counts"]})


@app.route("/api/ia/eval")
def api_ia_eval():
    """Metriques reelles lues depuis les metrics.json du depot."""
    files = {
        "anomaly": "ml/anomaly/metrics.json",
        "clustering": "ml/clustering/metrics.json",
        "families": "ml/clustering/families_metrics.json",
        "assistant_eval": "ml/assistant/eval_results.json",
        "assistant_holdout": "ml/assistant/eval_holdout_results.json",
    }
    out = {}
    for key, rel in files.items():
        try:
            with open(os.path.join(REPO_ROOT, rel), encoding="utf-8") as f:
                out[key] = json.load(f)
        except (OSError, ValueError):
            out[key] = None
    return jsonify(out)


@app.route("/")
def index():
    return send_from_directory(app.static_folder, "index.html")


if __name__ == "__main__":
    _ia_start_background()
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", 5000)), debug=False)
