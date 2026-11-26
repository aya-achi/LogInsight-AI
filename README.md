# LogInsight AI

Plateforme Big Data d'analyse de journaux applicatifs et de détection
d'incidents, conçue sur le dataset public **BGL (BlueGene/L)** — 4 747 963
lignes de logs système (~709 Mo) re-jouées à travers Kafka pour simuler un
flux temps réel (rejeu **historique**, pas de données naturellement temps réel).

Chaîne principale (v2) :

```
BGL.log → BGLProducer (Scala) → Kafka topic bgl-logs-full-v2
        → Spark Structured Streaming (BGLStreamingApp)
        → Parquet HDFS (parquet_v2 + parquet_v2_partitioned + fenêtres)
        → Impala (bgl.logs_full / bgl.logs_full_partitioned / bgl.log_windows)
        → Dashboard Flask
```

Chemin batch : Airflow → Spark (`BGLAnalyticsDemo` : RDD / DataFrame /
Spark SQL) → agrégats HDFS → `REFRESH` Impala.

## Problématique et objectifs

- Ingérer un flux de logs à haute cadence sans perte ;
- Parser des lignes hétérogènes (format 10 champs, contenu libre,
  enregistrements sans message) ;
- Stocker en colonnes (Parquet) avec table Impala partitionnée ;
- Exposer des requêtes SQL analytiques massives (Impala) ;
- Orchestrer le batch via Airflow et visualiser via un dashboard fiable —
  données réelles uniquement, aucune valeur simulée.

## Dataset BGL

- `data/raw/BGL.log` : 4 747 963 lignes, format à 10 champs
  (`label epoch date node time node_repeat type component level content`).
- 4 713 493 lignes parsées (99,27 %) ; **34 470 lignes non parsées**
  (`is_parsed=false`, conservées dans `raw_log`). Toutes sont des
  enregistrements BGL complets **sans message** : 9 champs, le champ
  `content` est vide alors que le parseur en exige 10 avec un contenu non
  vide. Ce ne sont ni des erreurs de format ni des lignes de continuation
  (vérifié dans Impala : 34 470 / 34 470 correspondent à l'en-tête BGL
  complet suivi d'un message vide).
- 316 lignes parsées ont des champs décalés (niveau hors référentiel BGL :
  `Kill` 306, `microseconds` 4, `single` 4, `0x00544eb8,` 2).
- Période événementielle : 2005.06.03 → 2006.01.04 (215 dates).
- `kafka_timestamp` = heure d'ingestion (2026) ≠ `time`/`date` = événement
  (2005-2006) : la distinction est préservée dans les requêtes et l'UI.
- BGL label = premier champ : `-` = non labellisé, sinon catégorie
  d'alerte (`APPREAD`, `KERNDTLB`, `KERNSOCK`, …) — proxy bruité seulement.

## Architecture et technologies

| Composant | Version | Rôle |
|---|---|---|
| Apache Kafka | 3.9.1 | topic canonique `bgl-logs-full-v2` (3 partitions), port externe 19092 |
| Apache Spark | 3.5.5 | Structured Streaming + batch RDD/DataFrame/SQL |
| Scala | 2.13.16 (producer) / 2.12.18 (Spark) | deux builds sbt **indépendants** |
| Hadoop / HDFS | 3.4.3 | NameNode :8020, WebUI :9870 |
| Apache Impala | 4.5.3 | SQL analytique via HS2 :21050 |
| Hive Metastore | 3.1 (image Impala HMS + Postgres) | catalogue unique, `thrift://hive-metastore-31:9083` |
| Apache Airflow | 3.3.2 | orchestration du batch (UI :18088) |
| Flask + impyla | — | dashboard :5000 |
| Parquet / Snappy | — | format colonne |

### Builds sbt (indépendants, pas un multi-module)

- `producer/` : sbt 2.0.12, Scala **2.13.16**, kafka-clients 3.9.1.
  Le JAR est **thin** (~6 Ko, classes seulement) : au runtime il faut
  kafka-clients 3.9.1 + scala-library 2.13.16 + slf4j/snappy/zstd/lz4
  (`sbt "export runtime:fullClasspath"`).
- `spark-processing/` : sbt 1.10.7, Scala **2.12.18**, Spark 3.5.5.
  JAR consommé par Airflow :
  `spark-processing/target/scala-2.12/bgl-spark-processing_2.12-1.0.0.jar`
  (monté en lecture seule dans les conteneurs Airflow).
- Sur Windows, le script bash `sbt` échoue sous Git Bash si le chemin
  Java contient un espace (`Cannot run program "C:/Program Files"`) :
  utiliser **`sbt.bat` sous PowerShell**.

### Java 11 (executors) vs Java 17 (driver)

- Executors Spark (`apache/spark:3.5.5`) : **OpenJDK 11**.
- Driver : dans Airflow (`deploy-mode=client`) : **OpenJDK 17**.
- Toute dépendance et tout le code applicatif doivent tourner sur **les
  deux**. Ne pas utiliser d'API > Java 11 sur le chemin executor.

## Structure du dépôt

```
producer/               BGLProducer.scala — producteur Kafka
spark-processing/       BGLStreamingApp, BGLParser, BGLAnalyticsDemo
  src/test/scala/       BGLParserSpec, BGLAnalyticsDemoSpec
docker/                 compose par service : hdfs, kafka, spark, impala, airflow
dashboard/              Flask (app.py) + frontend vanilla JS
sql/tables/             DDL de référence Impala (logs_full, partitioned, windows)
sql/queries/            Requêtes métier Impala
data/raw/BGL.log        Dataset source (~709 Mo, exclu de Git)
```

## Prérequis

- Docker Desktop + Docker Compose
- Java 17 (hôte, pour sbt) — les executors Spark tournent en Java 11
- sbt (Windows : `sbt.bat` sous PowerShell)
- Python 3 + `pip install flask impyla kafka-python`
- Fichiers `.env` locaux (non versionnés) : copier les `.env.example`
  de `docker/airflow/` et `docker/impala/`

## Ordre de démarrage (Docker)

```powershell
docker compose -f docker/hdfs/docker-compose.yml up -d
docker compose -f docker/kafka/docker-compose.yml up -d
docker compose -f docker/spark/docker-compose.yml up -d
docker compose -f docker/impala/docker-compose.yml up -d
docker compose -f docker/airflow/docker-compose.yml up -d
```

La stack Impala tient dans **un seul** fichier
`docker/impala/docker-compose.yml` : Hive Metastore 3.1 (Postgres) +
statestored / catalogd / impalad. Premier init du schéma HMS :
`docker/impala/init-hive-metastore-31.ps1` (une fois).

## Kafka : création / vérification du topic

```powershell
docker exec bigdata-kafka /opt/kafka/bin/kafka-topics.sh `
  --bootstrap-server localhost:9092 --create --topic bgl-logs-full-v2 `
  --partitions 3 --replication-factor 1

docker exec bigdata-kafka /opt/kafka/bin/kafka-get-offsets.sh `
  --bootstrap-server localhost:9092 --topic bgl-logs-full-v2
```

Total attendu après rejeu complet : **4 747 963** messages.

## Compilation

```powershell
cd producer;          sbt package
cd spark-processing;  sbt package
cd spark-processing;  sbt test      # ScalaTest, SparkSession local[2]
```

Exemple producteur (dataset complet, topic v2) :

```powershell
java -cp "<producer.jar>;<deps>" BGLProducer `
  ../data/raw/BGL.log 4747963 0 1 4747963 bgl-logs-full-v2
```

Le producteur utilise un **callback `send()`** : le bilan final affiche
lues / confirmées / échecs et le processus sort en code 1 en cas d'échec.

## Streaming Spark (lancé manuellement — non orchestré par Airflow)

Arguments de `BGLStreamingApp` :
`<kafkaBootstrap> <topic> <outputParquet> <checkpoint>
 [partitionedParquet partitionedCheckpoint windowsParquet windowsCheckpoint]`.

Les 4 arguments optionnels activent :

- **partitionné** : `partitionBy("pdate")`, `pdate = COALESCE(date,'(null)')`
  → `bgl.logs_full_partitioned` ;
- **fenêtré** : `COUNT(*)` par fenêtre de 1 min (**event time** = epoch
  BGL `timestamp`, watermark 2 min) × `level` × `component`,
  `is_parsed=true` uniquement → `bgl.log_windows`.

Ne **pas** relancer sur des chemins déjà remplis sans comprendre le checkpoint :
Spark reprend là où il s'est arrêté.

```powershell
docker run -d --name bigdata-spark-submit-v2 --hostname spark-submit-v2 `
  --network bigdata-loganalysis-network `
  -v "${PWD}/spark-processing/target/scala-2.12:/workspace/jars:ro" `
  apache/spark:3.5.5 /opt/spark/bin/spark-submit `
  --master spark://spark-master:7077 --deploy-mode client `
  --conf spark.driver.host=spark-submit-v2 --conf spark.driver.bindAddress=0.0.0.0 `
  --conf spark.hadoop.fs.defaultFS=hdfs://namenode:8020 `
  --class BGLStreamingApp `
  --jars hdfs://namenode:8020/data/libs/spark-sql-kafka-0-10_2.12-3.5.5.jar,`
        hdfs://namenode:8020/data/libs/spark-streaming-kafka-0-10-assembly_2.12-3.5.5.jar,`
        hdfs://namenode:8020/data/libs/kafka-clients-3.4.1.jar,`
        hdfs://namenode:8020/data/libs/commons-pool2-2.11.1.jar `
  /workspace/jars/bgl-spark-processing_2.12-1.0.0.jar `
  kafka:9092 bgl-logs-full-v2 `
  hdfs://namenode:8020/data/bgl/parquet_v2 `
  hdfs://namenode:8020/checkpoints/bgl_v2 `
  hdfs://namenode:8020/data/bgl/parquet_v2_partitioned `
  hdfs://namenode:8020/checkpoints/bgl_v2_partitioned `
  hdfs://namenode:8020/data/bgl/analytics_stream/windows `
  hdfs://namenode:8020/checkpoints/bgl_v2_windows
```

## Batch Spark via Airflow

DAG `bgl_analytics_pipeline` :
`check_hdfs_data` → `run_spark_analytics` → `validate_analytics` →
`refresh_impala`.

```powershell
docker exec bigdata-airflow-scheduler airflow dags trigger bgl_analytics_pipeline
```

Lit `/data/bgl/parquet_v2`, écrit `/data/bgl/analytics_full/level_counts`.
`refresh_impala` exécute `REFRESH` / `RECOVER PARTITIONS` / `COMPUTE STATS`
sur `bgl.logs_full`, `bgl.logs_full_partitioned` et `bgl.log_windows`
(impyla, HS2 `bigdata-impalad:21050`).

## Dashboard

```powershell
cd dashboard
pip install flask impyla kafka-python
python app.py   # → http://localhost:5000
```

5 vues : Overview, Analytics, Explorer, Quality, **Streaming Monitor**
(topic `bgl-logs-full-v2`, checkpoints `/checkpoints/bgl_v2`, table
`bgl.logs_full` sur `parquet_v2`).

## Tables Impala (base `bgl`)

| Table | Contenu | Lignes |
|---|---|---|
| `bgl.logs_full` | dataset complet, **LOCATION parquet_v2** | 4 747 963 |
| `bgl.logs_full_partitioned` | instantané partitionné par `pdate` | 4 747 963 |
| `bgl.log_windows` | COUNT par fenêtre 1 min × level × component | granulaire |

DDL : `sql/tables/*.sql` ; requêtes métier : `sql/queries/analytics.sql`.

### Partitions `pdate`

- `PARTITIONED BY (pdate STRING)` — `pdate = COALESCE(date, '(null)')`.
- **216 partitions de données** : 215 dates + `(null)` (34 470
  enregistrements sans message).
- `SHOW PARTITIONS` renvoie **217 lignes** : les 216 partitions plus la
  ligne de total Impala (`pdate='Total'`, 4 747 963 lignes). Ce n'est
  pas une 217ᵉ partition HDFS. Sur HDFS on voit 216 répertoires `pdate=*`
  plus `_spark_metadata` (ignoré par Impala).
- `EXPLAIN … WHERE pdate='2005.06.11'` → `partitions=1/216`.

## Limitations connues

- Rejeu **historique** : `kafka_timestamp` reflète l'ingestion, pas l'événement.
- Streaming non orchestré par Airflow (lancement manuel).
- Scala 2.13 (producer) vs 2.12 (Spark) — builds séparés, assumé.
- Watermark 2 min : les toutes dernières fenêtres d'event-time peuvent
  rester ouvertes tant qu'aucun événement plus tardif n'arrive.

## Documentation complémentaire

- `dashboard/README.md` — détails du dashboard et Streaming Monitor.
- `docker/hdfs/README.md` — exploitation HDFS.
