#!/usr/bin/env python3
"""Nom et description des familles de templates (point 4).

Pour chaque famille (bgl.template_clusters.family_id) :
  - stopwords FR/EN retirees des extraits de templates ;
  - les 10 templates les plus frequents de la famille sont envoyes au
    LLM (Groq, via ml/assistant) qui produit un nom court et une
    description ;
  - les colonnes family_name et family_description sont ajoutees au
    parquet clusters.parquet et a la table bgl.template_clusters ;
  - les noms sont enregistres dans families_metrics.json.

Stages :
  all   : noms generes par le LLM (Groq)
  reuse : noms repris de ml/clustering/families_metrics.json (depot),
          associes par family_label (termes TF-IDF, deterministes) puis
          par family_id ; aucun appel LLM. Utilise par le DAG.
Env   : IMPALA_HOST, IMPALA_PORT, WEBHDFS_URL, GROQ_API_KEY, LLM_MODEL,
        ML_METRICS_DIR
"""

import json
import os
import re
import sys
import tempfile
import time

import pandas as pd

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "anomaly"))
sys.path.insert(0, os.path.join(HERE, "..", "templates"))
sys.path.insert(0, os.path.join(HERE, "..", "assistant"))
sys.path.insert(0, HERE)

from train_iforest import (  # noqa: E402
    impala_connect,
    metrics_path,
    webhdfs_write_file,
)
from drain_templates import webhdfs_download  # noqa: E402
from cluster_templates import (  # noqa: E402
    HDFS_CLUSTERS_DIR,
    LOCAL_CLUSTERS,
    fetch_templates,
)

CLUSTERS_TABLE = "bgl.template_clusters"
REFERENCE_METRICS = os.path.join(HERE, "families_metrics.json")
TOP_N = 10

STOPWORDS = frozenset("""
a an the and or of to in on for with by is are was were be been it its
this that these those from at as not no do does did have has had will
would can could should may might must than then so such into over under
between during before after above below up down out off again further
once here there when where why how all any both each few more most other
some only own same too very just about against through per vs via
le la les un une des du de et en au aux est sont etait ete etre avoir
fait faire plus moins très bien mal aussi comme quand où qui que quoi
comment pourquoi combien contre entre sous sur dans pour par avec sans
vers chez entre lors selon parmi tout toute tous toutes autre autres
même memes ceci cela cela ceci celles ceux celle celui on nous vous
they he she we i you his her their our your my me him them us it
""".split())

_JOKER_RE = re.compile(r"<[^>]*>")
_TOKEN_RE = re.compile(r"[a-zA-Z][a-zA-Z0-9_.\-]*")


def clean_excerpt(template, max_words=18):
    """Extrait lisible : jokers retires, stopwords retires."""
    text = _JOKER_RE.sub(" ", str(template))
    words = [w for w in _TOKEN_RE.findall(text)
             if w.lower() not in STOPWORDS]
    return " ".join(words[:max_words])


def name_family(family_id, family_label, top_templates):
    """Appelle le LLM pour nommer la famille. Retourne (nom, desc)."""
    lines = []
    for tpl, cnt in top_templates:
        lines.append(f"- ({cnt} occ.) {clean_excerpt(tpl)}")
    body = "\n".join(lines)
    msgs = [
        {"role": "system", "content":
            "Tu nommes des familles de templates de logs BGL "
            "(BlueGene/L). Reponds EXACTEMENT au format :\n"
            "NOM: <nom court, 2 a 5 mots, en francais>\n"
            "DESCRIPTION: <une phrase decrit ce que ces logs "
            "rapportent>"},
        {"role": "user", "content":
            f"Famille {family_id} (termes actuels : {family_label}).\n"
            f"Templates les plus frequents :\n{body}"},
    ]
    try:
        import assistant
        out = assistant.llm_chat(msgs)
    except Exception as e:
        print(f"[name] famille {family_id} : LLM en echec ({e})")
        return family_label, ""
    name = desc = ""
    m = re.search(r"NOM\s*:\s*(.+)", out)
    if m:
        name = m.group(1).strip().strip('"')
    m = re.search(r"DESCRIPTION\s*:\s*(.+)", out, re.S)
    if m:
        desc = m.group(1).strip().split("\n")[0].strip('"')
    if not name:
        name = family_label
    return name, desc


def reference_names():
    """Noms deja attribues (depot) : {family_label: info}, {id: info}."""
    with open(REFERENCE_METRICS, encoding="utf-8") as f:
        ref = json.load(f).get("families", [])
    by_label = {str(r.get("family_label")): r for r in ref}
    by_id = {int(r["family_id"]): r for r in ref}
    return by_label, by_id


def stage_all(reuse=False):
    t0 = time.time()
    if reuse:
        by_label, by_id = reference_names()
        n_label = n_id = n_none = 0
    # clusters.parquet (family_id par template)
    local_in = os.path.join(tempfile.gettempdir(),
                            "bgl_template_clusters_in.parquet")
    webhdfs_download(f"{HDFS_CLUSTERS_DIR}/clusters.parquet", local_in)
    cl = pd.read_parquet(local_in)

    # templates (texte + volume)
    tpl = fetch_templates()
    df = cl.merge(tpl[["template_id", "template", "cnt"]],
                  on="template_id", how="left")
    print(f"[name] {len(df)} templates, "
          f"{df['family_id'].nunique()} familles")

    fam_info = {}
    for fid, g in df.groupby("family_id"):
        flabel = str(g["family_label"].iloc[0])
        top = (g.sort_values("cnt", ascending=False)
               .head(TOP_N)[["template", "cnt"]].values.tolist())
        if reuse:
            r = by_label.get(flabel)
            if r is not None:
                n_label += 1
            else:
                r = by_id.get(int(fid))
                n_id += r is not None
                n_none += r is None
            r = r or {}
            name = r.get("family_name") or flabel
            desc = r.get("family_description") or ""
        else:
            name, desc = name_family(int(fid), flabel, top)
        fam_info[int(fid)] = {
            "family_name": name,
            "family_description": desc,
            "family_label": flabel,
        }
        print(f"[name] famille {fid} -> {name!r}", flush=True)

    for col in ("family_name", "family_description"):
        df[col] = df["family_id"].map(
            lambda f: fam_info[int(f)][col])
    out = df[["template_id", "cluster_id", "family_id",
              "family_label", "family_name", "family_description",
              "top_terms"]].copy()
    out["cluster_id"] = out["cluster_id"].astype("int32")
    out["family_id"] = out["family_id"].astype("int32")
    out.to_parquet(LOCAL_CLUSTERS, index=False)
    webhdfs_write_file(f"{HDFS_CLUSTERS_DIR}/clusters.parquet",
                       LOCAL_CLUSTERS)

    conn = impala_connect()
    cur = conn.cursor()
    cur.execute(f"DROP TABLE IF EXISTS {CLUSTERS_TABLE}")
    cur.execute(
        f"""CREATE EXTERNAL TABLE {CLUSTERS_TABLE} (
          template_id BIGINT,
          cluster_id INT,
          family_id INT,
          family_label STRING,
          family_name STRING,
          family_description STRING,
          top_terms STRING
        ) STORED AS PARQUET
        LOCATION 'hdfs://namenode:8020{HDFS_CLUSTERS_DIR}'
        TBLPROPERTIES ('OBJCAPABILITIES'='EXTREAD,EXTWRITE')"""
    )
    conn.close()

    if reuse:
        print(f"[name] reprise : {n_label} par libelle, {n_id} par id, "
              f"{n_none} sans nom")
    in_path = metrics_path("clustering", "families_metrics.json")
    if os.path.exists(in_path):
        with open(in_path, encoding="utf-8") as f:
            metrics = json.load(f)
        for fam in metrics.get("families", []):
            info = fam_info.get(int(fam["family_id"]), {})
            fam["family_name"] = info.get("family_name", "")
            fam["family_description"] = info.get(
                "family_description", "")
        out_path = metrics_path("clustering", "families_metrics.json",
                                write=True)
        with open(out_path, "w", encoding="utf-8") as f:
            json.dump(metrics, f, indent=2, ensure_ascii=False,
                      default=str)

    print(f"[name] termine en {time.time() - t0:.0f}s")
    return fam_info


def main():
    reuse = len(sys.argv) > 1 and sys.argv[1] == "reuse"
    fam_info = stage_all(reuse=reuse)
    for fid in sorted(fam_info):
        i = fam_info[fid]
        print(f"{fid:>3} | {i['family_name']:<35} | "
              f"{i['family_description'][:90]}")


if __name__ == "__main__":
    sys.exit(main())
