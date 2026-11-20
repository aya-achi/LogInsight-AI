#!/usr/bin/env python3
"""Extraction de templates de logs BGL via Impala.

Masque le contenu des lignes parsees de bgl.logs_full dans cet ordre :
  noms de noeuds -> <NODE>, hex (0x.. et mots hex >= 8) -> <HEX>,
  adresses IP -> <IP>, chemins -> <PATH>, nombres -> <NUM>,
  puis compactage des espaces.

Sortie : parquet /data/bgl/ml/log_templates/templates.parquet
         + table externe Impala bgl.log_templates
           (template_id, template, component, cnt, labeled_cnt, top_label)

Stages : extract | refresh | all
Options : --source impala|parquet (defaut impala ; parquet lit
          PARQUET_DIR/*.parquet, ex. export local de parquet_v2)
Env    : IMPALA_HOST, IMPALA_PORT, WEBHDFS_URL, WEBHDFS_DATANODE_HOST,
          PARQUET_DIR
"""

import argparse
import glob
import os
import sys
import tempfile
import time

import pandas as pd

sys.path.insert(
    0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "anomaly")
)
from train_iforest import (  # noqa: E402
    impala_connect,
    webhdfs_write_file,
)

LOGS_TABLE = "bgl.logs_full"
TEMPLATES_TABLE = "bgl.log_templates"
HDFS_TEMPLATES_DIR = os.environ.get(
    "HDFS_TEMPLATES_DIR", "/data/bgl/ml/log_templates"
)
LOCAL_TEMPLATES = os.path.join(
    tempfile.gettempdir(), "bgl_log_templates.parquet"
)

# Ordre impose : noeuds, hex, IP, chemins, nombres.
# NB : pas de \b (echappements SQL), les motifs restent bornees par nature.
_PATTERNS = [
    (r"R[0-9]+-M[0-9]+-N[0-9]+(-[A-Za-z0-9:]+)+", "<NODE>"),
    (r"0x[0-9a-fA-F]+", "<HEX>"),
    (r"[0-9a-fA-F]{8,}", "<HEX>"),
    (r"[0-9]{1,3}(\.[0-9]{1,3}){3}", "<IP>"),
    (r"(/[A-Za-z0-9._~:-]+)+/?", "<PATH>"),
    (r"[0-9]+(\.[0-9]+)?", "<NUM>"),
]


def template_expr(col="content"):
    """Expression Impala produisant le template masque."""
    e = col
    for pat, tok in _PATTERNS:
        e = f"regexp_replace({e}, '{pat}', ' {tok} ')"
    return f"trim(regexp_replace({e}, ' +', ' '))"


def fetch_templates(conn):
    cur = conn.cursor()
    cur.execute(
        f"SELECT {template_expr()} AS template, component, "
        f"COUNT(*) AS cnt, "
        f"SUM(CASE WHEN label <> '-' THEN 1 ELSE 0 END) AS labeled_cnt "
        f"FROM {LOGS_TABLE} WHERE is_parsed = true "
        "GROUP BY template, component"
    )
    rows = cur.fetchall()
    conn.close()
    df = pd.DataFrame(
        rows, columns=["template", "component", "cnt", "labeled_cnt"]
    )
    return df


def fetch_top_labels(conn):
    """Label majoritaire par (template, component), lignes etiquetees."""
    cur = conn.cursor()
    cur.execute(
        f"SELECT {template_expr()} AS template, component, label, "
        f"COUNT(*) AS c "
        f"FROM {LOGS_TABLE} "
        "WHERE is_parsed = true AND label <> '-' "
        "GROUP BY template, component, label"
    )
    rows = cur.fetchall()
    conn.close()
    df = pd.DataFrame(rows, columns=["template", "component", "label", "c"])
    df = df.sort_values("c", ascending=False)
    top = df.drop_duplicates(["template", "component"])
    return top.set_index(["template", "component"])["label"]


# ------------------------------------------------------- source parquet

def mask_series(s):
    """Masquage pandas equivalent a template_expr() (meme ordre)."""
    e = s
    for pat, tok in _PATTERNS:
        e = e.str.replace(pat, f" {tok} ", regex=True)
    return e.str.replace(r" +", " ", regex=True).str.strip()


def fetch_parquet_aggregates(parquet_dir):
    """Lit des fichiers parquet locaux et agrege en pandas."""
    files = sorted(glob.glob(os.path.join(parquet_dir, "*.parquet")))
    if not files:
        raise RuntimeError(f"aucun parquet dans {parquet_dir}")
    cols = ["is_parsed", "label", "component", "content"]
    df = pd.concat(
        [pd.read_parquet(f, columns=cols) for f in files],
        ignore_index=True,
    )
    df = df[df["is_parsed"]]
    print(f"[extract] {len(df)} lignes parsees lues ({len(files)} fichiers)")

    df["template"] = mask_series(df["content"].fillna(""))
    df["is_labeled"] = df["label"].fillna("") != "-"
    labeled = df["is_labeled"]

    agg = (
        df.groupby(["template", "component"], sort=False)
        .agg(cnt=("content", "size"),
             labeled_cnt=("is_labeled", "sum"))
        .reset_index()
    )

    top = (
        df[labeled]
        .groupby(["template", "component", "label"], sort=False)
        .size()
        .reset_index(name="c")
        .sort_values("c", ascending=False)
        .drop_duplicates(["template", "component"])
        .set_index(["template", "component"])["label"]
    )
    agg["top_label"] = [
        top.get((t, c), "-")
        for t, c in zip(agg["template"], agg["component"])
    ]
    return agg[["template", "component", "cnt", "labeled_cnt", "top_label"]]


def stage_extract(source="impala"):
    t0 = time.time()
    if source == "parquet":
        parquet_dir = os.environ.get(
            "PARQUET_DIR",
            os.path.join(tempfile.gettempdir(), "bgl_pq_v2"),
        )
        df = fetch_parquet_aggregates(parquet_dir)
        print(f"[extract] {len(df)} couples (template, component)")
    else:
        conn = impala_connect()
        df = fetch_templates(conn)
        print(
            f"[extract] {len(df)} couples (template, component) "
            f"en {time.time() - t0:.0f}s"
        )
        conn = impala_connect()
        top_labels = fetch_top_labels(conn)
        print(
            f"[extract] labels majoritaires en {time.time() - t0:.0f}s "
            f"({len(top_labels)} couples)"
        )
        df["top_label"] = [
            top_labels.get((t, c), "-")
            for t, c in zip(df["template"], df["component"])
        ]
    df = df.sort_values(["template", "component"]).reset_index(drop=True)
    df.insert(0, "template_id", range(len(df)))
    df["cnt"] = df["cnt"].astype("int64")
    df["labeled_cnt"] = df["labeled_cnt"].astype("int64")
    df["top_label"] = df["top_label"].fillna("-").astype(str)

    n_distinct = int(df["template"].nunique())
    print(
        f"[extract] {len(df)} lignes, {n_distinct} templates distincts, "
        f"{int(df['cnt'].sum())} lignes couverte"
    )

    df.to_parquet(LOCAL_TEMPLATES, index=False)
    webhdfs_write_file(
        f"{HDFS_TEMPLATES_DIR}/templates.parquet", LOCAL_TEMPLATES
    )
    create_templates_table()
    print(
        f"[extract] termine en {time.time() - t0:.0f}s — "
        f"table {TEMPLATES_TABLE} prete"
    )
    return df


def create_templates_table():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(
        f"""CREATE EXTERNAL TABLE IF NOT EXISTS {TEMPLATES_TABLE} (
          template_id BIGINT,
          template STRING,
          component STRING,
          cnt BIGINT,
          labeled_cnt BIGINT,
          top_label STRING
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{HDFS_TEMPLATES_DIR}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()


def stage_refresh():
    conn = impala_connect()
    cur = conn.cursor()
    for stmt in (
        f"REFRESH {TEMPLATES_TABLE}",
        f"COMPUTE STATS {TEMPLATES_TABLE}",
    ):
        cur.execute(stmt)
        while cur.has_result_set:
            cur.fetchall()
    conn.close()
    print(f"[refresh] {TEMPLATES_TABLE} OK")


def stage_all(source="impala"):
    stage_extract(source)
    stage_refresh()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "stage", choices=["extract", "refresh", "all"],
        nargs="?", default="all",
    )
    parser.add_argument(
        "--source", choices=["impala", "parquet"], default="impala"
    )
    args = parser.parse_args()
    t0 = time.time()
    if args.stage == "refresh":
        stage_refresh()
    elif args.stage == "extract":
        stage_extract(args.source)
    else:
        stage_all(args.source)
    print(f"[{args.stage}] termine en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    sys.exit(main())
