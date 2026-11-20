#!/usr/bin/env python3
"""Assistant de questions sur les logs BGL (module 3).

Boucle : question -> retrieval (FastEmbed + FAISS) -> LLM propose un
SELECT -> validation sqlglot + execution Impala -> LLM repond ->
verification automatique des chiffres.

Config (env) :
  GROQ_API_KEY   (obligatoire, jamais affichee)
  LLM_PROVIDER   (defaut groq)
  LLM_MODEL      (defaut openai/gpt-oss-120b, repli openai/gpt-oss-20b)
  LLM_BASE_URL   (defaut https://api.groq.com/openai/v1)
  IMPALA_HOST / IMPALA_PORT
  ASSISTANT_INDEX_DIR (defaut <ce dossier>/index)
"""

import json
import os
import re
import sys
import threading
import time
import urllib.request

import numpy as np

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.abspath(os.path.join(HERE, "..", ".."))

GROQ_BASE_URL = os.environ.get(
    "LLM_BASE_URL", "https://api.groq.com/openai/v1"
)
LLM_MODEL = os.environ.get("LLM_MODEL", "openai/gpt-oss-120b")
LLM_MODEL_FALLBACK = os.environ.get(
    "LLM_MODEL_FALLBACK", "openai/gpt-oss-20b"
)
LLM_TEMPERATURE = 0.0
IMPALA_HOST = os.environ.get("IMPALA_HOST", "localhost")
IMPALA_PORT = int(os.environ.get("IMPALA_PORT", "21050"))
INDEX_DIR = os.environ.get(
    "ASSISTANT_INDEX_DIR", os.path.join(HERE, "index")
)
SQL_TIMEOUT = 60
MAX_ROWS = 200
TOP_K = 6

ALLOWED_TABLES = {
    "bgl.logs_full_partitioned",
    "bgl.log_windows",
    "bgl.anomaly_scores",
    "bgl.log_templates",
    "bgl.template_clusters",
}
ALLOWED_BARE = {t.split(".", 1)[1] for t in ALLOWED_TABLES}

TABLE_DESCRIPTIONS = {
    "bgl.logs_full_partitioned":
        "Logs BGL partitionnes par pdate (date evennement YYYY.MM.DD). "
        "TROIS NIVEAUX DE COMPTAGE a distinguer : "
        "(1) lignes brutes = COUNT(*) = 4 747 963 (toutes les lignes) ; "
        "(2) lignes parsees = WHERE is_parsed = 4 713 493 — denomminateur "
        "par defaut pour toute part ou tout pourcentage sur les niveaux, "
        "composants ou labels ; "
        "(3) lignes agregees dans bgl.log_windows = 4 713 485 (la derniere "
        "fenetre est encore ouverte, 8 lignes manquent) — a utiliser pour "
        "les series temporelles, PAS pour les totaux exacts. "
        "Colonnes : log_id, raw_log, kafka_timestamp, is_parsed, label, "
        "timestamp (epoch), date, node, time, node_repeat, type, "
        "component, level, content. label<>'-' indique un evenement "
        "etiquete BGL.",
    "bgl.log_windows":
        "Agregation streaming par fenetre d'1 minute (heure "
        "d'evenement) x level x component : window_start, window_end, "
        "level, component, count. Total = 4 713 485 lignes (8 lignes "
        "manquantes, derniere fenetre ouverte). A utiliser pour les "
        "volumes et tendances temporelles, PAS pour les totaux exacts "
        "ni les parts/percentages (preferez les lignes parsees de "
        "logs_full_partitioned : is_parsed = 4 713 493).",
    "bgl.anomaly_scores":
        "Scores IsolationForest par minute active : window_start, "
        "window_end, total, fatal_part, error_part, n_components, "
        "delta_total, anomaly_score (plus haut = plus anormal), "
        "is_anomaly, split (train/test), has_label_event.",
    "bgl.log_templates":
        "Templates Drain3 des contenus de logs : template_id, "
        "template (avec <*>) , component, cnt (lignes), labeled_cnt, "
        "top_label. 493 templates.",
    "bgl.template_clusters":
        "Appartenance des templates aux clusters/familles : "
        "template_id, cluster_id (KMeans, 145), family_id (25), "
        "family_label (termes), family_name et family_description "
        "(nom et description generes par LLM), top_terms.",
}


# ------------------------------------------------------------------ sqlglot

def validate_sql(sql):
    """Retourne (sql_normalise, erreur). SELECT simple, tables
    autorisees, LIMIT 200 impose."""
    import sqlglot
    from sqlglot import exp

    sql = (sql or "").strip().rstrip(";").strip()
    if not sql:
        return None, "requete vide"
    try:
        stmts = sqlglot.parse(sql, read="hive")
    except Exception as e:
        return None, f"syntaxe SQL invalide : {e}"
    if len(stmts) != 1 or stmts[0] is None:
        return None, "une seule instruction SQL autorisee"
    tree = stmts[0]
    if not isinstance(tree, exp.Select):
        return None, "seule une requete SELECT est autorisee"

    tables = set()
    for t in tree.find_all(exp.Table):
        name = t.name
        db = t.db
        full = f"{db}.{name}" if db else name
        if full in ALLOWED_TABLES:
            tables.add(full)
        elif name in ALLOWED_BARE and not db:
            tables.add(f"bgl.{name}")
        else:
            return None, f"table non autorisee : {full or name}"
    if not tables:
        return None, "aucune table autorisee referencee"

    # LIMIT 200 impose
    limit = tree.args.get("limit")
    if limit is None:
        tree = tree.limit(MAX_ROWS)
    else:
        try:
            n = int(limit.expression.this)
        except Exception:
            n = MAX_ROWS
        if n > MAX_ROWS:
            tree = tree.limit(MAX_ROWS)
    return tree.sql(dialect="hive"), None


def execute_sql(sql, timeout=SQL_TIMEOUT):
    """Execute le SELECT via impyla avec timeout ; retourne
    (colonnes, lignes, erreur, duree_s)."""
    from impala.dbapi import connect

    result = {}

    def _run():
        try:
            conn = connect(
                host=IMPALA_HOST, port=IMPALA_PORT,
                auth_mechanism="NOSASL", use_ssl=False,
            )
            try:
                cur = conn.cursor()
                cur.execute(sql)
                cols = ([d[0] for d in cur.description]
                        if cur.description else [])
                rows = cur.fetchall()
                result["cols"], result["rows"] = cols, rows
            finally:
                conn.close()
        except Exception as e:
            result["error"] = str(e)

    th = threading.Thread(target=_run, daemon=True)
    t0 = time.time()
    th.start()
    th.join(timeout)
    elapsed = time.time() - t0
    if th.is_alive():
        return None, None, f"timeout ({timeout}s) — requete annulee", elapsed
    if "error" in result:
        return (None, None,
                f"erreur SQL : {result['error'][:300]}", elapsed)
    if "rows" not in result:
        return None, None, "aucun resultat retourne", elapsed
    return result["cols"], result["rows"], None, elapsed


def rows_to_text(cols, rows, max_rows=50):
    if not rows:
        return "(aucune ligne)"
    lines = [" | ".join(str(c) for c in cols)]
    for r in rows[:max_rows]:
        lines.append(" | ".join("NULL" if v is None else str(v)
                                for v in r))
    if len(rows) > max_rows:
        lines.append(f"... ({len(rows)} lignes au total)")
    return "\n".join(lines)


# ---------------------------------------------------------------------- llm

_client = None
_model_used = None


def _get_client():
    global _client
    if _client is None:
        from openai import OpenAI
        key = os.environ.get("GROQ_API_KEY")
        if not key:
            raise RuntimeError("GROQ_API_KEY non definie")
        _client = OpenAI(base_url=GROQ_BASE_URL, api_key=key)
    return _client


def _strip_reasoning(text):
    """Retire le raisonnement eventuel, garde la reponse finale."""
    if not text:
        return ""
    # chaines <think>...</think>
    text = re.sub(r"<think>.*?</think>", "", text, flags=re.S)
    text = re.sub(r"<reasoning>.*?</reasoning>", "", text, flags=re.S)
    # gpt-oss : parfois un prefixe 'reasoning' repete ; on garde le dernier
    # bloc non vide
    parts = [p.strip() for p in re.split(r"\n\s*\n", text) if p.strip()]
    return parts[-1] if parts else text.strip()


def llm_chat(messages, max_retries=3):
    """Appel LLM avec retry backoff sur 429 et repli de modele."""
    global _model_used
    client = _get_client()
    models = [LLM_MODEL] if LLM_MODEL == LLM_MODEL_FALLBACK else [
        LLM_MODEL, LLM_MODEL_FALLBACK
    ]
    last_err = None
    for model in models:
        for attempt in range(max_retries):
            try:
                resp = client.chat.completions.create(
                    model=model,
                    messages=messages,
                    temperature=LLM_TEMPERATURE,
                )
                _model_used = model
                msg = resp.choices[0].message
                content = msg.content or ""
                # certains modeles renvoient le raisonnement dans un
                # champ dedie ; on ne garde que content
                return _strip_reasoning(content)
            except Exception as e:
                last_err = e
                name = type(e).__name__
                if "RateLimit" in name or "429" in str(e):
                    wait = 2 ** (attempt + 1)
                    m = re.search(r"retry after (\d+)", str(e), re.I)
                    if m:
                        wait = int(m.group(1))
                    print(f"[assistant] 429 rate limit, retry dans "
                          f"{wait}s (modele {model})")
                    time.sleep(wait)
                    continue
                if "NotFound" in name or "does not exist" in str(e):
                    print(f"[assistant] modele {model} indisponible, "
                          f"repli")
                    break
                raise
    raise RuntimeError(f"LLM indisponible : {last_err}")


def extract_sql(text):
    """Extrait la premiere requete SELECT d'une reponse LLM."""
    if not text:
        return None
    m = re.search(r"```(?:sql)?\s*(.*?)```", text, re.S | re.I)
    cand = m.group(1) if m else text
    m2 = re.search(r"(SELECT\b.*)", cand, re.S | re.I)
    if not m2:
        return None
    sql = m2.group(1).strip().rstrip(";")
    # tronquer a la premiere fin de requete si du texte suit
    return sql


# ---------------------------------------------------------------- retrieval

_index = None
_docs = None


def _table_cards():
    cards = []
    for t, desc in TABLE_DESCRIPTIONS.items():
        cards.append({
            "id": f"table:{t}",
            "kind": "table",
            "text": f"Table {t}. {desc}",
        })
    return cards


def _fetch_cluster_cards():
    """Fiches templates + familles depuis bgl.template_clusters."""
    from impala.dbapi import connect
    conn = connect(host=IMPALA_HOST, port=IMPALA_PORT,
                   auth_mechanism="NOSASL", use_ssl=False)
    cur = conn.cursor()
    cur.execute(
        "SELECT tc.template_id, lt.template, lt.component, lt.cnt, "
        "lt.labeled_cnt, lt.top_label, tc.cluster_id, tc.family_id, "
        "tc.family_label, tc.family_name, tc.family_description, "
        "tc.top_terms "
        "FROM bgl.template_clusters tc "
        "JOIN bgl.log_templates lt ON tc.template_id = lt.template_id"
    )
    rows = cur.fetchall()
    conn.close()
    cards = []
    fam_agg = {}
    for (tid, tpl, comp, cnt, lc, tl, cid, fid, flab, fname, fdesc,
         tterms) in rows:
        cards.append({
            "id": f"tpl:{tid}",
            "kind": "template",
            "text": (
                f"Template {tid} : « {tpl} » | composant {comp} | "
                f"{cnt} lignes | {lc} lignes étiquetées | "
                f"label principal {tl} | cluster {cid} "
                f"({tterms}) | famille {fid} «{flab}» "
                f"nommée «{fname}» : {fdesc}"
            ),
        })
        fam_agg.setdefault(
            (fid, flab, fname, fdesc), []).append(cnt)
    for (fid, flab, fname, fdesc), cnts in fam_agg.items():
        cards.append({
            "id": f"fam:{fid}",
            "kind": "family",
            "text": (
                f"Famille {fid} « {fname} » ({flab}) : {fdesc} | "
                f"{len(cnts)} templates, {sum(cnts)} lignes cumulées"
            ),
        })
    return cards


def _incident_cards():
    """Fiches incidents redigees UNIQUEMENT depuis metrics.json."""
    cards = []
    am_path = os.path.join(REPO, "ml", "anomaly", "metrics.json")
    cm_path = os.path.join(REPO, "ml", "clustering", "metrics.json")
    if os.path.exists(am_path):
        am = json.load(open(am_path, encoding="utf-8"))
        if "window_2005_12_01_16_35" in am:
            w = am["window_2005_12_01_16_35"]
            cards.append({
                "id": "incident:rbs-2005-12-01",
                "kind": "incident",
                "text": (
                    "Episode 2005-12-01 16:35 UTC : "
                    f"{w['labeled_lines']} lignes étiquetées, "
                    f"{w['distinct_labels']} labels distincts. "
                    "Pic de volume KERNEL sans label BGL "
                    "(faux positif IF)."
                ),
            })
        top = am.get("top20_if_alerts_no_fatal", [])[:5]
        for a in top:
            cards.append({
                "id": f"incident:if-{a.get('window_start')}",
                "kind": "incident",
                "text": (
                    f"Alerte IF sans FATAL le {a.get('window_start')} : "
                    f"{a.get('total')} lignes, "
                    f"erreur {a.get('error_part', 0):.1%}, "
                    f"score {a.get('anomaly_score', 0):.3f}, "
                    f"composant dominant {a.get('dominant_component')}"
                ),
            })
        le = am.get("incident_eval")
        if le:
            cards.append({
                "id": "incident:summary",
                "kind": "incident",
                "text": (
                    "Evaluation incidents (test, ecart<=2min) : "
                    f"{le['real_incidents']} incidents reels, "
                    f"{le['real_incidents_detected']} detectes, "
                    f"{le['false_alert_incidents']} fausses alertes"
                ),
            })
    if os.path.exists(cm_path):
        cm = json.load(open(cm_path, encoding="utf-8"))
        rbs = cm.get("rbs_check", {})
        for h in rbs.get("rbs_signal_handler", [])[:1]:
            cards.append({
                "id": "incident:rbs-template",
                "kind": "incident",
                "text": (
                    f"Template « rbs signal handler » "
                    f"({h.get('cnt')} lignes) : cluster "
                    f"{h.get('cluster_id')}"
                ),
            })
    return cards


def build_documents():
    docs = _table_cards() + _incident_cards()
    docs += _fetch_cluster_cards()
    return docs


def build_index():
    """Construit l'index FAISS + docs.jsonl."""
    os.makedirs(INDEX_DIR, exist_ok=True)
    docs = build_documents()
    texts = [d["text"] for d in docs]
    print(f"[assistant] {len(docs)} documents a indexer")

    from fastembed import TextEmbedding
    embedder = TextEmbedding("BAAI/bge-small-en-v1.5")
    embs = list(embedder.embed(texts))
    E = np.array(embs, dtype=np.float32)
    E /= np.maximum(np.linalg.norm(E, axis=1, keepdims=True), 1e-12)

    import faiss
    index = faiss.IndexFlatIP(E.shape[1])
    index.add(E)
    faiss.write_index(index, os.path.join(INDEX_DIR, "index.faiss"))
    with open(os.path.join(INDEX_DIR, "docs.jsonl"), "w",
              encoding="utf-8") as f:
        for d in docs:
            f.write(json.dumps(d, ensure_ascii=False) + "\n")
    print(f"[assistant] index ecrit ({E.shape})")
    return docs


def _load_index():
    global _index, _docs
    if _docs is not None:
        return _index, _docs
    import faiss
    _index = faiss.read_index(os.path.join(INDEX_DIR, "index.faiss"))
    _docs = [
        json.loads(l)
        for l in open(os.path.join(INDEX_DIR, "docs.jsonl"),
                      encoding="utf-8")
    ]
    return _index, _docs


def retrieve(question, k=TOP_K):
    if not os.path.exists(os.path.join(INDEX_DIR, "index.faiss")):
        build_index()
    index, docs = _load_index()
    from fastembed import TextEmbedding
    embedder = TextEmbedding("BAAI/bge-small-en-v1.5")
    q = np.array(list(embedder.embed([question])), dtype=np.float32)
    q /= max(np.linalg.norm(q), 1e-12)
    scores, idxs = index.search(q, k)
    return [(docs[int(i)], float(s)) for i, s in zip(idxs[0], scores[0])]


# ------------------------------------------------------------- verification

_NUM_RE = re.compile(r"\d[\d\s\u202f.,]*\d|\d")


def _norm_num(s):
    s = s.replace("\u202f", " ").replace(" ", "")
    s = s.replace(",", ".") if re.search(r"\d,\d", s) else s.replace(",", "")
    return s.rstrip(".")


def extract_numbers(text):
    return [_norm_num(m.group(0)) for m in _NUM_RE.finditer(text or "")]


def verify_answer(answer, tool_outputs):
    """Chaque nombre de la reponse doit figurer dans les sorties
    d'outils (SQL + documents retrouves)."""
    hay = " ".join(tool_outputs)
    hay_norm = re.sub(r"[\s,]", "", hay.replace(",", "."))
    nums = [n for n in extract_numbers(answer) if len(n) >= 2]
    missing = []
    for n in nums:
        nn = n.replace(".", "")
        if nn not in hay_norm.replace(".", "") and n not in hay_norm:
            missing.append(n)
    return {
        "verified": not missing,
        "missing_numbers": missing,
        "n_numbers_checked": len(nums),
    }


# -------------------------------------------------------------------- ask

SQL_SYSTEM = """Tu es un assistant SQL pour une plateforme d'analyse de \
logs BGL (BlueGene/L). Tu disposes des tables :
{schema}

Regles STRICTES :
- Reponds UNIQUEMENT avec une requete SELECT (dialecte Impala/Hive).
- Pas de texte autour, pas de markdown, pas de point-virgule final.
- N'utilise QUE les tables listees ci-dessus.
- Ajoute une clause LIMIT si pertinent (max 200).
- Pour les volumes par niveau utilise bgl.log_windows ; pour le \
detail ligne par ligne bgl.logs_full_partitioned (filtrer par pdate \
si possible) ; pour les anomalies bgl.anomaly_scores ; pour les \
templates bgl.log_templates et bgl.template_clusters.
- DENOMBREMENT : distinguer toujours (a) lignes brutes COUNT(*) = \
4 747 963, (b) lignes parsees WHERE is_parsed = 4 713 493 — \
denominateur par defaut pour parts et pourcentages sur niveaux, \
composants, labels — et (c) lignes agregees log_windows = \
4 713 485, reservees aux series temporelles. Si la question est \
ambigue, precise dans ta reponse le denominateur utilise.
- timestamp est un epoch (secondes) et un mot RESERVE : toujours \
l'ecrire entre backticks `timestamp`. Pour filtrer une minute, \
FLOOR(CAST(`timestamp` AS BIGINT)/60) = <minute_idx>.
- Les dates evenement sont dans la colonne `date` (format YYYY.MM.DD) \
et pdate pour le partitionnement. Pour une date precise, filtrer \
sur logs_full_partitioned avec pdate = 'YYYY.MM.DD' (partition prune).
- log_windows.window_start est un TIMESTAMP : ne jamais le comparer a un BIGINT, a unix_timestamp, ni envelopper dans TO_DATE/DATE(). Pour TOUTE question sur une date/jour precis ou tout comptage exact de lignes, utiliser logs_full_partitioned.pdate = 'YYYY.MM.DD' — jamais log_windows.
- Pour un volume par label parmi les templates : WHERE top_label <> '-' puis SUM(labeled_cnt) GROUP BY top_label (jamais SUM(cnt), jamais COUNT(*)). Pour le volume par famille/cluster : JOIN template_clusters avec log_templates et SUM(cnt).
"""

ANSWER_SYSTEM = """Tu reponds a une question sur les logs BGL en francais. \
REGLE ABSOLUE : chaque chiffre cite doit provenir du resultat SQL \
ou des documents fournis. Si la reponse n'est pas dans les donnees, \
dis « pas de donnees pour repondre ». Sois concis (2-5 phrases). \
STRUCTURE OBLIGATOIRE de ta reponse :
1. La reponse directe en une phrase, avec les chiffres du resultat SQL.
2. Eventuellement une courte precision.
3. En derniere ligne : « Requete : » suivie de la requete SQL en ligne.
INTERDIT : recopier la requete SQL sans donner la reponse, ou repondre \
uniquement par la requete. Pour une part ou un pourcentage, precise \
le denominateur utilise (lignes parsees is_parsed = 4 713 493 par \
defaut ; lignes brutes = 4 747 963 ; fenetres = 4 713 485)."""


def ask(question):
    t0 = time.time()
    retrieved = retrieve(question)
    docs_text = "\n".join(f"- {d['text']}" for d, _ in retrieved)
    schema = "\n".join(
        f"- {t}: {d}" for t, d in TABLE_DESCRIPTIONS.items()
    )

    # 1) proposition de SQL
    msgs = [
        {"role": "system", "content": SQL_SYSTEM.format(schema=schema)},
        {"role": "user", "content":
            f"Documents recuperes :\n{docs_text}\n\nQuestion : {question}"},
    ]
    raw_sql = llm_chat(msgs)
    sql, err = validate_sql(extract_sql(raw_sql) or "")
    sql_out = None
    rows_text = ""
    sql_error = err
    cols = rows = None
    if not err:
        cols, rows, sql_error, _ = execute_sql(sql)
        sql_out = sql
        if not sql_error:
            rows_text = rows_to_text(cols, rows)
    # auto-correction : une seule retentative avec l'erreur en contexte
    if sql_error:
        msgs.append({"role": "assistant", "content": raw_sql})
        msgs.append({"role": "user", "content":
            f"Cette requete a echoue : {sql_error}\n"
            "Corrige-la (meme regles : un seul SELECT, tables "
            "autorisees) et renvoie uniquement la nouvelle requete."})
        raw_sql2 = llm_chat(msgs)
        sql2, err2 = validate_sql(extract_sql(raw_sql2) or "")
        if not err2:
            cols2, rows2, sql_error2, _ = execute_sql(sql2)
            if not sql_error2:
                cols, rows, sql, sql_error = cols2, rows2, sql2, None
                sql_out = sql
                rows_text = rows_to_text(cols, rows)

    tool_outputs = [docs_text]
    if rows_text:
        tool_outputs.append(rows_text)

    # 2) reponse finale
    if sql_error:
        answer = f"Requete refusee ou en echec : {sql_error}."
        sql_out = extract_sql(raw_sql)
    else:
        result_ctx = (
            f"Requete executee :\n{sql}\n\nResultat :\n{rows_text}"
        )
        msgs2 = [
            {"role": "system", "content": ANSWER_SYSTEM},
            {"role": "user", "content":
                f"Question : {question}\n\n{result_ctx}\n\n"
                f"Documents :\n{docs_text}"},
        ]
        answer = llm_chat(msgs2)
        # si la reponse ne cite aucun chiffre present dans le resultat
        # SQL (reponse = requete seule), on retente une fois
        body = re.sub(r"(?im)^\s*re[qc]u[êe]te\b.*$", "", answer)
        body = re.sub(r"```(?:sql)?\s*(.*?)```", "", body, flags=re.S)
        result_nums = set(extract_numbers(rows_text))
        cited = {n for n in extract_numbers(body)
                 if n in result_nums or n.replace(".", "") in
                 {m.replace(".", "") for m in result_nums}}
        if rows and not cited:
            msgs2.append({"role": "user", "content":
                "Ta reponse ne cite aucun chiffre du resultat SQL. "
                "Reponds en une phrase complete qui donne explicitement "
                "la valeur demandee (ex. « La date la plus chargee est "
                "2005.07.09 avec 381708 lignes »), puis la requete en "
                "derniere ligne."})
            answer = llm_chat(msgs2)

    # verification : on ignore la ligne « Requete : » (le SQL n'est pas
    # une source de chiffres)
    answer_for_verify = re.sub(
        r"(?im)^\s*re[qc]u[êe]te\b.*$", "", answer)
    ver = verify_answer(answer_for_verify, tool_outputs)
    if not ver["verified"]:
        answer = (answer.rstrip() +
                  "\n\n_(reponse non verifiee : certains chiffres ne "
                  "proviennent pas des sorties d'outils)_")
    return {
        "question": question,
        "answer": answer,
        "sql": sql_out,
        "sql_error": sql_error,
        "verified": ver["verified"],
        "missing_numbers": ver["missing_numbers"],
        "n_numbers_checked": ver["n_numbers_checked"],
        "retrieved": [d["id"] for d, _ in retrieved],
        "model": _model_used,
        "elapsed_s": round(time.time() - t0, 2),
    }


def main():
    try:
        sys.stdout.reconfigure(encoding="utf-8")
    except Exception:
        pass
    q = " ".join(sys.argv[1:]) or input("Question : ")
    res = ask(q)
    print(json.dumps(res, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
