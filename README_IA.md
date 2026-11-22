# LogInsight AI — modules IA (branche `ia`)

Plateforme d'analyse des logs BGL (BlueGene/L) avec trois modules expérimentaux :
détection d'anomalies, extraction/structuration de templates, et assistant
de questions en langage naturel.

> **Statut** : recherche/expérimentation. Les métriques ci-dessous sont réelles
> mais mesurées sur une **rejouée historique** du dataset BGL et une vérité
> terrain **bruitée** — ce ne sont pas des validations de production.

## Architecture

```mermaid
flowchart LR
    subgraph Data["Données (socle, inchangé)"]
        BGL[("BGL 4 747 963 lignes<br/>parquet_v2 / logs_full_partitioned")]
        KW["bgl.log_windows<br/>1 min"]
        AS["bgl.anomaly_scores"]
        LT["bgl.log_templates<br/>493 templates Drain3"]
        TC["bgl.template_clusters<br/>145 clusters → 25 familles"]
        MT["bgl.minute_templates<br/>70 150 paires"]
    end

    subgraph ML["Modules IA (ml/)"]
        IF["anomaly/<br/>IsolationForest + règle FATAL"]
        DR["templates/<br/>Drain3 + minute_templates"]
        CL["clustering/<br/>TF-IDF + KMeans + familles"]
        ASST["assistant/<br/>Groq + FAISS + SQL validé"]
    end

    BGL --> KW --> IF --> AS
    BGL --> DR --> LT --> CL --> TC
    DR --> MT
    ASST -.->|"SQL SELECT-only<br/>5 tables"| AS
    ASST -.->|"retrieval FAISS"| LT
    ASST -.->|"retrieval FAISS"| TC

    subgraph UI["Dashboard Flask (:5000)"]
        V1["Vue IA : Anomalies / Incidents"]
        V2["Explorateur familles"]
        V3["Assistant + Évaluation"]
    end
    AS & MT & TC --> V1
    TC --> V2
    ASST --> V3
```

## Module 1 — Détection d'anomalies (`ml/anomaly/`)

- Fenêtres d'1 minute actives (`total > 0`), 27 665 minutes.
- Features : `total`, `fatal_part`, `error_part`, `n_components`,
  `delta_total`, `minutes_since_prev_activity`.
- IsolationForest ; seuil choisi sur les 10 % finaux du train (F1 max),
  appliqué tel quel au test.
- Alerte hybride : `fatal_part > 0 OR (score > seuil AND fatal_part = 0)`.
- Sortie : `bgl.anomaly_scores` + `/data/bgl/ml/anomaly_scores/scores.parquet`.
- DAG : `extract_features → train_score_iforest → refresh_impala`.

## Module 2 — Templates et clustering (`ml/templates/`, `ml/clustering/`)

- Masquage regex (dates/heures en lettres, hex, nœuds, IP, chemins, nombres)
  puis **Drain3** (`sim_th=0.45`, `depth=4`) sur les Parquet en flux.
- **493 templates** (vs 3 253 en extraction regex — comparatif conservé dans
  `bgl.log_templates_regex`). 120 templates suffisent pour 99 % des lignes.
- `bgl.minute_templates` : `(window_start, template_id, cnt)` pour les
  minutes actives — **70 150 lignes**, 27 666 minutes, 0 `template_id`
  orphelin, sommes par minute identiques aux `log_windows`.
- Clustering : TF-IDF (424 features) + KMeans, k testé 10→150,
  **k=145 retenu** (silhouette 0,4824, maximum intérieur).
- Niveau « famille » : KMeans sur les 145 clusters, k testé 15–25,
  **k=25** (silhouette 0,0703). `family_name`/`family_description`
  générés par Groq à partir des 10 templates les plus fréquents.

## Module 3 — Assistant (`ml/assistant/`)

- Groq (API compatible OpenAI), `openai/gpt-oss-120b`, température 0,
  repli `openai/gpt-oss-20b`, backoff exponentiel sur 429.
- Retrieval : FastEmbed `BAAI/bge-small-en-v1.5` + FAISS sur 531 documents
  (5 schémas de tables, 493 fiches templates, 25 fiches familles,
  incidents issus des `metrics.json`).
- SQL : SELECT unique, sqlglot (dialecte hive), 5 tables autorisées,
  `LIMIT 200` imposé, timeout 60 s, auto-correction une fois sur erreur.
- Vérification automatique : chaque nombre de la réponse doit figurer
  dans les sorties SQL/documents, sinon badge « non vérifié ».
- Endpoint : `POST /api/assistant`.

## Métriques réelles

| Module | Métrique | Valeur |
|---|---|---|
| IF (test) | précision / rappel / F1 | 0,696 / 0,310 / 0,429 |
| IF (test) | ROC-AUC / PR-AUC | 0,949 / 0,545 |
| IF hybride | F1 | 0,782 |
| Baseline `fatal_ratio>0` | F1 | 0,819 |
| Clusters | pureté / NMI (lignes étiquetées) | 0,793 / 0,841 |
| Familles | k / silhouette | 25 / 0,0703 |
| Assistant (15 q) | exactitude | 100 % (15/15), 0 non vérifiée |
| Assistant holdout (15 q × 3) | exactitude moyenne | **91,1 %**, 13/15 justes 3/3, 0 non vérifiée |

Sources : `ml/anomaly/metrics.json`, `ml/clustering/metrics.json`,
`ml/clustering/families_metrics.json`, `ml/assistant/eval_results.json`,
`ml/assistant/eval_holdout_results.json` — affichées telles quelles
dans la vue « Évaluation » du dashboard.

## Limites (honnêteté)

- **Vérité terrain bruitée** : les labels BGL sont imparfaits ; le F1 IF
  (~0,43) et la pureté des clusters (~0,79) reflètent cette limite.
- **Familles peu structurées** : silhouette famille 0,07 — regroupement
  grossier, utile pour naviguer, pas pour des conclusions fines.
- **LLM non déterministe** : Groq peut varier d'un run à l'autre ;
  l'exactitude holdout (91,1 %) est une mesure sur un run figé,
  pas une garantie. Chaque réponse affiche son SQL et son badge de
  vérification.
- Rejeu **historique** du dataset via Kafka : pas du temps réel naturel.

## Lancement

```bash
# 1. Infra (depuis la racine)
docker compose -f docker/hdfs/docker-compose.yml up -d
docker compose -f docker/kafka/docker-compose.yml up -d
# + impala, hive-metastore, spark selon docker/*/docker-compose.yml

# 2. Dashboard (hôte)
cd dashboard && python app.py        # http://localhost:5000 → vue « IA »

# 3. Variables assistant
export GROQ_API_KEY=...              # jamais affichée ni commitée
export LLM_MODEL=openai/gpt-oss-120b

# 4. Pipeline ML (manuel, via Airflow http://localhost:18088)
#    DAG bgl_ml_pipeline :
#    extract_features → train_score_iforest → refresh_impala
#    build_templates → cluster_templates → refresh_templates
#                     → build_minute_templates

# Scripts autonomes (hôte, parquet locaux dans %TEMP%/bgl_pq_v2)
python ml/templates/minute_templates.py            # extraction complète
python ml/templates/minute_templates.py publish    # re-publier le parquet
```

## Fichiers

- `ml/anomaly/train_iforest.py` — features, IF, score, table `anomaly_scores`
- `ml/templates/drain_templates.py` — masquage + Drain3 → `log_templates`
- `ml/templates/minute_templates.py` — `(minute, template_id, cnt)`
- `ml/clustering/cluster_templates.py` — TF-IDF + KMeans → `template_clusters`
- `ml/clustering/families.py`, `name_families.py` — familles + noms Groq
- `ml/assistant/assistant.py` — retrieval FAISS + SQL + vérification
- `dashboard/app.py` — routes `/api/ia/*` et `/api/assistant`
- `dashboard/static/` — vue IA (anomalies, incidents, explorateur,
  assistant, évaluation)
