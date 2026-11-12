# LogInsight AI — Dashboard

Tableau de bord analytique des logs BGL. Backend Flask + impyla (Impala HS2),
frontend vanilla JS sans dépendance externe.

## Prérequis

- Infrastructure Docker Compose démarrée (Impala HS2 sur `localhost:21050`).
- `pip install flask impyla kafka-python`

## Lancement

```bash
cd dashboard
python app.py
# → http://localhost:5000
```

Variables d'environnement optionnelles : `IMPALA_HOST`, `IMPALA_PORT`.
La source de données se choisit dans l'interface (sélecteur « Source ») ;
les tables autorisées sont définies dans `ALLOWED_TABLES` (`app.py`).

## Données affichées

- **`bgl.logs_full`** (défaut) : dataset BGL complet — 4 747 963 lignes
  via Kafka (`bgl-logs-full-v2`) → Spark Structured Streaming →
  Parquet HDFS (`/data/bgl/parquet_v2`).
- **`bgl.logs_full_partitioned`** : même dataset, partitionné par `pdate`.

Aucune donnée n'est simulée : chaque graphique correspond à une requête SQL
réelle sur Impala.

## Vue Streaming Monitor

Cinquième vue : supervision du pipeline
Kafka (`bgl-logs-full-v2`) → Spark Structured Streaming (`BGL-Log-Streaming`)
→ Parquet HDFS (`/data/bgl/parquet_v2`, checkpoint `/checkpoints/bgl_v2`)
→ Impala (`bgl.logs_full`).

- **Actualisation** : automatique toutes les 8 s tant que la vue est ouverte
  (logs récents : 30 s). Date de dernière actualisation affichée.
- **Endpoints** : `GET /api/streaming/status` et
  `GET /api/streaming/recent-logs`.
- **Sources** : Spark master UI (`localhost:18080`), Kafka (`localhost:19092`,
  kafka-python), WebHDFS (`localhost:9870`), Impala HS2.
- **Honnêteté des métriques** : chaque service défaillant affiche
  « indisponible » ; le lag est une *estimation* (offsets produits − lignes
  persistées) car les offsets commités du checkpoint Spark sont binaires.
- **Variables d'environnement** : `STREAM_TOPIC`, `KAFKA_BOOTSTRAP`,
  `SPARK_MASTER_JSON`, `WEBHDFS_URL`, `STREAM_APP_NAME`.
