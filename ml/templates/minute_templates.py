#!/usr/bin/env python3
"""Table de liaison minute x template : bgl.minute_templates.

Rejoue une passe Drain3 identique a drain_templates.py ( memes masques,
memes parametres sim_th=0.45 / depth=4, memes fichiers parquet_v2)
en accumulant (minute_epoch, cluster_id) -> cnt pour les lignes
is_parsed uniquement. Le mapping cluster_id -> template_id est
reconstruit avec exactement le meme tri (cnt desc, template asc) que
drain_templates.py, ce qui garantit la coherence avec
bgl.log_templates.template_id.

Sortie : /data/bgl/ml/minute_templates/minute_templates.parquet
         table externe bgl.minute_templates
         (window_start TIMESTAMP, template_id BIGINT, cnt BIGINT)

Stages : extract | refresh | all
Env    : PARQUET_DIR (defaut %TEMP%/bgl_pq_v2), WEBHDFS_URL,
         WEBHDFS_DATANODE_HOST
"""

import os
import sys
import tempfile
import time
from collections import Counter

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "anomaly"))
sys.path.insert(0, HERE)

from train_iforest import impala_connect, webhdfs_write_file  # noqa: E402
from drain_templates import (  # noqa: E402
    BATCH_SIZE,
    DEPTH,
    SIM_TH,
    ensure_parquet_dir,
    mask_text,
)

HDFS_DIR = "/data/bgl/ml/minute_templates"
TABLE = "bgl.minute_templates"
LOCAL_OUT = os.path.join(tempfile.gettempdir(),
                         "bgl_minute_templates.parquet")
PARQUET_DIR = os.environ.get(
    "PARQUET_DIR",
    os.path.join(tempfile.gettempdir(), "bgl_pq_v2"),
)


def stage_extract(parquet_dir):
    from drain3 import TemplateMiner
    from drain3.template_miner_config import TemplateMinerConfig

    t0 = time.time()
    ensure_parquet_dir(parquet_dir)
    files = sorted(
        f for f in os.listdir(parquet_dir) if f.endswith(".parquet")
    )
    cfg = TemplateMinerConfig()
    cfg.drain_sim_th = SIM_TH
    cfg.drain_depth = DEPTH
    miner = TemplateMiner(config=cfg)

    pair_cnt = Counter()   # (minute_epoch, cluster_id) -> n
    cid_cnt = Counter()    # cluster_id -> n (pour le tri template_id)
    total = 0

    for fname in files:
        pf = pq.ParquetFile(os.path.join(parquet_dir, fname))
        for batch in pf.iter_batches(
            batch_size=BATCH_SIZE,
            columns=["is_parsed", "timestamp", "content"],
        ):
            pdf = batch.to_pandas()
            pdf = pdf[pdf["is_parsed"]]
            if pdf.empty:
                continue
            masked = pdf["content"].fillna("").map(mask_text)
            minutes = (pdf["timestamp"].fillna("0")
                       .astype("int64") // 60).to_numpy()
            for m, minute in zip(masked, minutes):
                res = miner.add_log_message(m)
                cid = res.get("cluster_id") if res else None
                total += 1
                if cid is None:
                    continue
                pair_cnt[(int(minute), cid)] += 1
                cid_cnt[cid] += 1
        print(f"[minute_tpl] {fname}: {total} lignes, "
              f"{len(pair_cnt)} paires, {time.time() - t0:.0f}s",
              flush=True)

    # mapping cluster_id -> template_id : meme tri que
    # drain_templates.stage_extract (cnt desc, template asc) pour
    # garantir la coherence avec bgl.log_templates.template_id
    cid2tpl = {
        c.cluster_id: c.get_template() for c in miner.drain.clusters
    }
    items = [
        (cid, cid2tpl.get(cid, f"<cluster {cid}>"), cnt)
        for cid, cnt in cid_cnt.items()
    ]
    tdf = pd.DataFrame(items, columns=["cid", "template", "cnt"])
    tdf = tdf.sort_values(["cnt", "template"], ascending=[False, True])
    tdf["template_id"] = range(len(tdf))
    cid2tid = dict(zip(tdf["cid"], tdf["template_id"]))

    rows = []
    for (minute, cid), cnt in pair_cnt.items():
        tid = cid2tid.get(cid)
        if tid is None:
            continue
        rows.append((minute * 60, int(tid), int(cnt)))
    out = pd.DataFrame(rows, columns=["window_start", "template_id",
                                      "cnt"])
    out["window_start"] = pd.to_datetime(out["window_start"],
                                         unit="s")
    out["template_id"] = out["template_id"].astype("int64")
    out["cnt"] = out["cnt"].astype("int64")
    out = out.sort_values(["window_start", "template_id"])
    out.to_parquet(LOCAL_OUT, index=False)
    print(f"[minute_tpl] {len(out)} lignes ecrites "
          f"({out['window_start'].nunique()} minutes actives, "
          f"{time.time() - t0:.0f}s)")
    return out


def refresh_table():
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {TABLE}")
    cur.execute(
        f"""CREATE EXTERNAL TABLE {TABLE} (
          window_start TIMESTAMP,
          template_id BIGINT,
          cnt BIGINT
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{HDFS_DIR}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()
    # verification
    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(f"SELECT COUNT(*) FROM {TABLE}")
    n = cur.fetchone()[0]
    conn.close()
    print(f"[minute_tpl] {TABLE} : {n} lignes")
    return n


def stage_all():
    df = stage_extract(PARQUET_DIR)
    webhdfs_write_file(f"{HDFS_DIR}/minute_templates.parquet", LOCAL_OUT)
    return refresh_table()


def stage_publish():
    webhdfs_write_file(f"{HDFS_DIR}/minute_templates.parquet", LOCAL_OUT)
    return refresh_table()


def main():
    t0 = time.time()
    if len(sys.argv) > 1 and sys.argv[1] == "publish":
        stage_publish()
    else:
        stage_all()
    print(f"[minute_tpl] termine en {time.time() - t0:.1f}s")


if __name__ == "__main__":
    sys.exit(main())
