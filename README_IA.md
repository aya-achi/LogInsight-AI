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
- Frise du dashboard : vue par défaut = score **maximal par jour**
  (215 jours actifs), ligne pointillée du seuil IF (0,62, lu dans
  `metrics.json`), couleur du jour = aucune alerte / règle FATAL /
  IF seule / les deux (FATAL et IF sur des minutes différentes du même
  jour comptent comme « les deux »). Clic sur un jour → minutes actives
  du jour sur un axe 0–24 h ; clic sur une minute → détail + top 5
  templates ; bouton « Retour aux jours » ; un seul filtre Du/Au.
  Lien direct : `#ia/anomalies/2005-12-01/16:35`.

## Module 2 — Templates et clustering (`ml/templates/`, `ml/clustering/`)

- Masquage regex (dates/heures en lettres, hex, nœuds, IP, chemins, nombres)
  puis **Drain3** (`sim_th=0.45`, `depth=4`) sur les Parquet en flux.
- **493 templates** (vs 3 253 en extraction regex — comparatif conservé dans
  `bgl.log_templates_regex`). 120 templates suffisent pour 99 % des lignes.
- `bgl.minute_templates` : `(window_start, template_id, cnt)` pour les
  minutes actives — **70 150 lignes**, 27 666 minutes, 0 `template_id`
  orphelin, sommes par minute identiques aux `log_windows`. La minute
  en plus par rapport à `anomaly_scores` (27 665) est 2006-01-04 16:00
  (8 lignes), postérieure à la dernière fenêtre de `log_windows`.
- Clustering : TF-IDF (424 features) + KMeans, k testé 10→150,
  **k=145 retenu** (silhouette 0,4824, maximum intérieur).
- Niveau « famille » : KMeans sur les 145 clusters, k testé 15–25,
  **k=25** (silhouette 0,0703). `family_name`/`family_description`
  générés par Groq à partir des 10 templates les plus fréquents.
- **Familles figées** : le KMeans des familles n'est pas reproductible
  d'un environnement à l'autre (scikit-learn 1.8.0 / numpy 2.3.4 sur
  l'hôte → silhouette 0,0703 ; scikit-learn 1.9.1 / numpy 2.5.3 dans
  Airflow → autre partition, silhouette 0,0666). L'affectation
  cluster → famille d'origine est donc versionnée dans
  `ml/clustering/family_assignment.csv` ; `families.py --frozen`
  l'applique (silhouette recalculée : 0,0703) et
  `name_families.py reuse` reprend les noms sans appel LLM.
  Le clustering k=145, lui, est recalculé et reproduit à l'identique.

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

## Pipeline Airflow `bgl_ml_pipeline`

```
extract_features → train_score_iforest → refresh_impala
build_templates → cluster_templates → build_families (--frozen)
                → name_families (reuse) → refresh_templates
build_templates → build_minute_templates
```

- Une tâche à la fois (`max_active_tasks=1`) ; scheduler limité à
  2,5 Go (1 Go ne suffisait pas : processus tué au démarrage de
  `build_templates`, `memory.peak` = limite).
- `ml/` est monté en lecture seule ; les `metrics.json` du DAG sont
  écrits dans `ML_METRICS_DIR=/tmp/bgl_ml_metrics` (conteneur), ceux
  du dépôt ne sont pas modifiés.
- `drain3==0.9.11` épingle `cachetools==4.2.1`, incompatible avec les
  contraintes Airflow 3.3.2 (`cachetools==7.1.8`) : installé avec
  `--no-deps` (+ `jsonpickle`). Avec `max_clusters` non défini, Drain3
  stocke ses clusters dans un `dict` et n'utilise pas cachetools.

Run de référence (26/11/2026, run `manual__2026-11-26T17:22:59`,
succès, 1 387 s au total, streaming arrêté) :

| Tâche | Durée |
|---|---|
| build_templates | 670,8 s |
| cluster_templates | 95,5 s |
| build_families | 22,7 s |
| extract_features | 18,2 s |
| train_score_iforest | 30,0 s |
| name_families | 7,6 s |
| refresh_impala | 7,7 s |
| build_minute_templates | 501,9 s |
| refresh_templates | 5,6 s |

Tables après le run, comparées à celles construites à la main
(nombre de lignes, sommes, cardinalités) : `anomaly_scores` 27 665,
`log_templates` 493, `log_templates_regex` 3 253, `minute_templates`
70 150, `template_clusters` 493 — **identiques**. Ligne à ligne,
`template_clusters` a les mêmes `cluster_id`, `family_id`,
`family_name`, `family_description` ; seuls différaient alors
`family_label` (ordre des termes ex æquo) et `top_terms` (termes de
poids nul), corrigés ensuite (voir « Termes des clusters »).

### Termes des clusters (`top_terms`, `family_label`)

Les listes de termes étaient prises par `np.argsort(...)[-n:]` : quand
un cluster avait moins de 8 termes non nuls, la liste était complétée
par des termes de poids nul, et l'ordre des ex æquo dépendait de la
version de numpy (ex. « xer, written, write, with » sur l'hôte,
« exec, executing, exit, exited » dans Airflow). `rank_terms`
(`cluster_templates.py`) ne garde que les poids non nuls, triés par
poids décroissant arrondi à 1e-6 puis par terme.

Vérification (26/11/2026) : `template_clusters` régénérée sur l'hôte
(scikit-learn 1.8.0) puis dans le conteneur Airflow (1.9.1) →
**identique sur les 493 lignes et les 6 colonnes**. Par rapport à la
table d'origine : mêmes `cluster_id`, `family_id`, `family_name`,
`family_description` ; `top_terms` modifié sur 347 lignes (76 clusters
ont désormais moins de 8 termes, 0 terme de poids nul) ;
`family_label` réordonné pour 5 familles (mêmes termes).

## Dashboard : données IA en mémoire

Les 4 tables IA (`anomaly_scores`, `minute_templates`,
`log_templates`, `template_clusters`) sont chargées au démarrage dans
un thread de fond, rechargées toutes les 10 min (`IA_RELOAD_SECONDS`)
ou via `POST /api/ia/reload`. Les routes `/api/ia/*` lisent la
mémoire ; un rechargement en échec garde la version précédente.
`GET /api/ia/status` donne l'heure, la durée et les comptes du
dernier chargement.

Mesures (hôte, `127.0.0.1`, médiane de 5 appels à chaud) :

| Route | Avant (Impala par appel) froid / chaud | Après (mémoire) froid / chaud |
|---|---|---|
| `/api/ia/minute` (01/12/2005 16:35) | 0,611 s / 0,689 s | 0,006 s / 0,006 s |
| `/api/ia/incidents` | 1,122 s / 0,014 s* | 0,033 s / 0,013 s |
| `/api/ia/families` | 0,415 s / 0,013 s* | 0,007 s / 0,007 s |
| `/api/ia/daily` (frise par jour) | — | 0,380 s / 0,006 s |
| `/api/ia/minutes?day=2005-12-01` | — | 0,008 s / 0,008 s |

\* avant : cache de réponse 300 s, la requête Impala revient à
l'expiration. Chargement complet du store : 5,0 à 6,6 s (4 mesures,
Impala libre), 68 s pendant un run du DAG. Le premier appel après
démarrage attend la fin de ce chargement.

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
- **Assistant** : test du 26/11 « Combien de minutes actives ont un
  anomaly_score supérieur au seuil le 1er décembre 2005 ? » → réponse
  « 1 » avec un seuil inventé de 0,7 (badge vérifié, car le nombre vient
  bien du SQL) ; la bonne valeur avec le seuil réel 0,6239 est 33. Le
  badge vérifie la provenance des nombres, pas la justesse du SQL.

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
#    DAG bgl_ml_pipeline (voir section dédiée) ; après un run :
curl -X POST http://127.0.0.1:5000/api/ia/reload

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
  (`--frozen` / `reuse` pour le DAG)
- `ml/clustering/family_assignment.csv` — affectation cluster → famille figée
- `ml/assistant/assistant.py` — retrieval FAISS + SQL + vérification
- `dashboard/app.py` — routes `/api/ia/*` et `/api/assistant`
- `dashboard/static/` — vue IA (anomalies, incidents, explorateur,
  assistant, évaluation)
