#!/usr/bin/env python3
"""Extraction de templates BGL avec Drain3 (iteration 2).

Lit les Parquet de parquet_v2 en flux (iter_batches), pre-masque le
contenu par regex puis alimente un TemplateMiner Drain3
(sim_th=0.45, depth=4). Accumule en parallele les compteurs de la
methode regex ( memes masques ) pour comparaison.

Masquage prealable (ordre) :
  dates/heures en lettres (jour, mois, PDT/PST) -> <DATE>,
  tokens hex >= 2 chars avec >= 1 lettre a-f et 1 chiffre -> <HEX>,
  noeuds -> <NODE>, IP -> <IP>, chemins -> <PATH>, nombres -> <NUM>.

Sorties :
  /data/bgl/ml/log_templates/templates.parquet (version Drain3)
  /data/bgl/ml/log_templates_regex/templates.parquet (version regex)
  tables bgl.log_templates / bgl.log_templates_regex
  ml/templates/metrics.json

Stages : extract | refresh | all
Options : --parquet-dir DIR (defaut $PARQUET_DIR ou %TEMP%/bgl_pq_v2)
           --source hdfs  -> telecharge d'abord parquet_v2 via WebHDFS
Env    : WEBHDFS_URL, WEBHDFS_DATANODE_HOST
"""

import argparse
import json
import os
import re
import sys
import tempfile
import time
from collections import Counter

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "anomaly")
)
from train_iforest import (  # noqa: E402
    _http,
    _hdfs_url,
    impala_connect,
    webhdfs_write_file,
)

HDFS_PARQUET_DIR = "/data/bgl/parquet_v2"
HDFS_DRAIN_DIR = "/data/bgl/ml/log_templates"
HDFS_REGEX_DIR = "/data/bgl/ml/log_templates_regex"
TEMPLATES_TABLE = "bgl.log_templates"
REGEX_TABLE = "bgl.log_templates_regex"
METRICS_PATH = os.path.join(
    os.path.dirname(os.path.abspath(__file__)), "metrics.json"
)

SIM_TH = 0.45
DEPTH = 4
BATCH_SIZE = 100_000

# ---------------------------------------------------------------- masquage
_MASK_RES = [
    (re.compile(r"\b(?:Sun|Mon|Tue|Wed|Thu|Fri|Sat)[a-z]*\b", re.I), "<DATE>"),
    (re.compile(r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)"
                r"[a-z]*\b", re.I), "<DATE>"),
    (re.compile(r"\b(?:PDT|PST|UTC|GMT)\b"), "<DATE>"),
    (re.compile(r"(?=[0-9a-fA-F]*[0-9])(?=[0-9a-fA-F]*[a-fA-F])"
                r"[0-9a-fA-F]{2,}"), "<HEX>"),
    (re.compile(r"R[0-9]+-M[0-9]+-N[0-9]+(-[A-Za-z0-9:]+)+"), "<NODE>"),
    (re.compile(r"[0-9]{1,3}(\.[0-9]{1,3}){3}"), "<IP>"),
    (re.compile(r"(/[A-Za-z0-9._~:-]+)+/?"), "<PATH>"),
    (re.compile(r"[0-9]+(\.[0-9]+)?"), "<NUM>"),
]
_WS_RE = re.compile(r" +")


def mask_text(text):
    e = text
    for rx, tok in _MASK_RES:
        e = rx.sub(f" {tok} ", e)
    return _WS_RE.sub(" ", e).strip()


# ------------------------------------------------------------------ hdfs dl

def webhdfs_listdir(path):
    status, _, body = _http("GET", f"{_hdfs_url(path)}?op=LISTSTATUS")
    if status != 200:
        raise RuntimeError(f"LISTSTATUS {path} -> HTTP {status}")
    return [
        f["pathSuffix"] for f in json.loads(body)["FileStatuses"]["FileStatus"]
    ]


def webhdfs_download(hdfs_path, local_path):
    status, headers, _ = _http("GET", f"{_hdfs_url(hdfs_path)}?op=OPEN")
    if status not in (200, 307):
        raise RuntimeError(f"OPEN {hdfs_path} -> HTTP {status}")
    location = headers.get("Location") or headers.get("location")
    if location:
        from urllib.parse import urlsplit, urlunsplit
        dn = os.environ.get("WEBHDFS_DATANODE_HOST")
        if dn:
            p = urlsplit(location)
            location = urlunsplit((p.scheme, dn, p.path, p.query, p.fragment))
        status, _, data = _http("GET", location)
    else:
        _, _, data = _http("GET", f"{_hdfs_url(hdfs_path)}?op=OPEN")
    if status != 200:
        raise RuntimeError(f"READ {hdfs_path} -> HTTP {status}")
    with open(local_path, "wb") as f:
        f.write(data)


def ensure_parquet_dir(parquet_dir):
    """Retourne le repertoire parquet (telecharge via WebHDFS si vide)."""
    if glob_has_parquet(parquet_dir):
        return
    os.makedirs(parquet_dir, exist_ok=True)
    for name in webhdfs_listdir(HDFS_PARQUET_DIR):
        if name.endswith(".parquet"):
            webhdfs_download(
                f"{HDFS_PARQUET_DIR}/{name}",
                os.path.join(parquet_dir, name),
            )
            print(f"[fetch] {name} telecharge")


def glob_has_parquet(d):
    import glob as _g
    return bool(_g.glob(os.path.join(d, "*.parquet")))


# ---------------------------------------------------------------- extract

def stage_extract(parquet_dir):
    from drain3 import TemplateMiner
    from drain3.template_miner_config import TemplateMinerConfig

    t0 = time.time()
    files = sorted(
        f for f in os.listdir(parquet_dir) if f.endswith(".parquet")
    )
    if not files:
        raise RuntimeError(f"aucun parquet dans {parquet_dir}")

    cfg = TemplateMinerConfig()
    cfg.drain_sim_th = SIM_TH
    cfg.drain_depth = DEPTH
    miner = TemplateMiner(config=cfg)
    drain_cnt = Counter()
    drain_labels = {}   # template -> Counter(label)
    drain_comps = {}    # template -> Counter(component)
    drain_none = 0
    regex_cnt = Counter()

    total = 0
    for fname in files:
        pf = pq.ParquetFile(os.path.join(parquet_dir, fname))
        for batch in pf.iter_batches(
            batch_size=BATCH_SIZE,
            columns=["is_parsed", "label", "component", "content"],
        ):
            pdf = batch.to_pandas()
            pdf = pdf[pdf["is_parsed"]]
            if pdf.empty:
                continue
            masked = pdf["content"].fillna("").map(mask_text)
            labels = pdf["label"].fillna("").to_numpy()
            comps = pdf["component"].fillna("").to_numpy()

            regex_cnt.update(masked)

            for m, lab, comp in zip(masked, labels, comps):
                res = miner.add_log_message(m)
                cid = res.get("cluster_id") if res else None
                total += 1
                if cid is None:
                    drain_none += 1
                    continue
                drain_cnt[cid] += 1
                if lab != "-":
                    drain_labels.setdefault(cid, Counter())[lab] += 1
                drain_comps.setdefault(cid, Counter())[comp] += 1
            print(
                f"[extract] {fname}: {total} lignes, "
                f"{len(drain_cnt)} templates drain, "
                f"{time.time() - t0:.0f}s"
            )

    # ---------------- assemblage DataFrame version Drain3
    cid2tpl = {
        c.cluster_id: c.get_template() for c in miner.drain.clusters
    }
    rows = []
    for cid, cnt in drain_cnt.items():
        tpl = cid2tpl.get(cid, f"<cluster {cid}>")
        lab_c = drain_labels.get(cid, Counter())
        comp_c = drain_comps.get(cid, Counter())
        top_label = lab_c.most_common(1)[0][0] if lab_c else "-"
        top_comp = comp_c.most_common(1)[0][0] if comp_c else "-"
        rows.append(
            (tpl, top_comp, cnt, sum(lab_c.values()), top_label)
        )
    df = pd.DataFrame(
        rows, columns=["template", "component", "cnt",
                       "labeled_cnt", "top_label"]
    )
    df = df.sort_values(["cnt", "template"], ascending=[False, True])
    df.insert(0, "template_id", range(len(df)))
    df["cnt"] = df["cnt"].astype("int64")
    df["labeled_cnt"] = df["labeled_cnt"].astype("int64")

    n_drain = len(df)
    n_regex = len(regex_cnt)

    # couverture 99 %
    cum = df["cnt"].cumsum()
    total_lines = int(df["cnt"].sum())
    n99 = int((cum <= 0.99 * total_lines).sum()) + 1

    metrics = {
        "sim_th": SIM_TH,
        "depth": DEPTH,
        "pre_masking": "dates/hex/node/ip/path/num",
        "lines_processed": int(total),
        "drain_unmatched": int(drain_none),
        "n_drain_templates": n_drain,
        "n_regex_templates": n_regex,
        "templates_for_99pct": n99,
        "top20_drain": [
            {"template": r.template, "cnt": int(r.cnt)}
            for r in df.head(20).itertuples()
        ],
    }

    # ---------------- version regex (meme masquage, groupe par texte)
    rdf = pd.DataFrame(
        [(t, c) for t, c in regex_cnt.items()],
        columns=["template", "cnt"],
    ).sort_values(["cnt", "template"], ascending=[False, True])
    rdf.insert(0, "template_id", range(len(rdf)))
    rdf["component"] = "-"
    rdf["labeled_cnt"] = 0
    rdf["top_label"] = "-"
    rdf = rdf[["template_id", "template", "component", "cnt",
               "labeled_cnt", "top_label"]]

    local_drain = os.path.join(tempfile.gettempdir(),
                               "bgl_templates_drain.parquet")
    local_regex = os.path.join(tempfile.gettempdir(),
                                "bgl_templates_regex.parquet")
    df.to_parquet(local_drain, index=False)
    rdf.to_parquet(local_regex, index=False)
    webhdfs_write_file(
        f"{HDFS_DRAIN_DIR}/templates.parquet", local_drain
    )
    webhdfs_write_file(
        f"{HDFS_REGEX_DIR}/templates.parquet", local_regex
    )
    create_table(TEMPLATES_TABLE, HDFS_DRAIN_DIR)
    create_table(REGEX_TABLE, HDFS_REGEX_DIR)

    with open(METRICS_PATH, "w", encoding="utf-8") as f:
        json.dump(metrics, f, indent=2, ensure_ascii=False)

    print(
        f"[extract] drain={n_drain} templates, regex={n_regex} ; "
        f"99% couvertes par {n99} templates drain ; "
        f"{time.time() - t0:.0f}s"
    )
    return df


def create_table(name, hdfs_dir):
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        f"""CREATE EXTERNAL TABLE IF NOT EXISTS {name} (
          template_id BIGINT,
          template STRING,
          component STRING,
          cnt BIGINT,
          labeled_cnt BIGINT,
          top_label STRING
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{hdfs_dir}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()


def stage_refresh():
    conn = impala_connect()
    cur = conn.cursor()
    for t in (TEMPLATES_TABLE, REGEX_TABLE):
        for stmt in (f"REFRESH {t}", f"COMPUTE STATS {t}"):
            cur.execute(stmt)  # DDL sans resultat : pas de fetch
    conn.close()
    print("[refresh] tables templates OK")


def stage_all(parquet_dir, source):
    if source == "hdfs":
        ensure_parquet_dir(parquet_dir)
    stage_extract(parquet_dir)
    stage_refresh()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage", choices=["extract", "refresh", "all"],
        nargs="?", default="all",
    )
    parser.add_argument(
        "--source", choices=["local", "hdfs"], default="local"
    )
    parser.add_argument(
        "--parquet-dir",
        default=os.environ.get(
            "PARQUET_DIR",
            os.path.join(tempfile.gettempdir(), "bgl_pq_v2"),
        ),
    )
    args = parser.parse_args()
    t0 = time.time()
    if args.stage == "refresh":
        stage_refresh()
    else:
        stage_all(args.parquet_dir, args.source)
    print(f"[{args.stage}] termine en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    sys.exit(main())
