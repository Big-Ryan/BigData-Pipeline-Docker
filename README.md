# Pipeline Big Data Temps Réel — Docker

> MySQL · Debezium · Kafka · Hadoop HDFS · Apache Spark · Hue  
> IUC — Institut Universitaire de la Côte | 3IL 4 | Douala, Cameroun

---

## Architecture globale

```
MySQL Master (binlog)
  └── Réplication binlog ──► MySQL Slave
  └── Debezium CDC ─────────► Kafka Topics
                                 ├── dbz.demo_finale.succes
                                 └── dbz.boutique.ventes
                                         │
                               HDFS Sink Connector
                                         │
                                  Hadoop HDFS
                                    ├── PySpark (batch)
                                    ├── PySpark Streaming (temps réel)
                                    └── Hue (visualisation)
```

**Résultat clé :** un `INSERT` dans MySQL Master est visible dans Spark Streaming en **moins de 5 secondes**.

---

## Stack technique

| Composant | Image / Version | Port | Rôle |
|---|---|---|---|
| namenode | bde2020/hadoop-namenode:2.0.0 | 9870, 9000 | Cerveau HDFS |
| datanode | bde2020/hadoop-datanode:2.0.0 | — | Stockage données |
| resourcemanager | bde2020/hadoop-resourcemanager:2.0.0 | 8088 | Gestion YARN |
| nodemanager | bde2020/hadoop-nodemanager:2.0.0 | — | Exécution tâches |
| historyserver | bde2020/hadoop-historyserver:2.0.0 | 8188 | Historique jobs |
| zookeeper | confluentinc/cp-zookeeper:7.4.0 | — | Coordination Kafka |
| kafka | confluentinc/cp-kafka:7.4.0 | 9092 | Bus de messages |
| kafka-connect | quay.io/debezium/connect:2.7 | 8083 | CDC + HDFS Sink |
| mysql-master | mysql:8.4 | 3306 | Base de production |
| mysql-slave | mysql:8.4 | 3307 | Réplication binlog |
| hue | gethue/hue:latest | 8888 | UI HDFS |
| spark | installé dans namenode | — | PySpark 3.3.0 |

---

## Démarrage rapide

### 1. Démarrer tous les services

```bash
docker start namenode datanode resourcemanager nodemanager historyserver \
             zookeeper kafka kafka-connect mysql-master mysql-slave hue
```

### 2. Vérifier les connecteurs Debezium et HDFS Sink

```powershell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/mysql-debezium-connector/status"
Invoke-RestMethod -Uri "http://localhost:8083/connectors/hdfs-sink-connector/status"
```

### 3. Tester le pipeline complet

```bash
# Insérer dans MySQL Master
docker exec -it mysql-master mysql -u root -prootpass \
  -e "INSERT INTO demo_finale.succes VALUES (99, 'test', 'pipeline');"

# Vérifier l'arrivée dans HDFS
docker exec -it namenode bash -c \
  "hdfs dfs -ls /topics/dbz.demo_finale.succes/partition=0/"
```

---

## Configuration Debezium

```json
{
  "connector.class": "io.debezium.connector.mysql.MySqlConnector",
  "database.hostname": "mysql-master",
  "database.port": "3306",
  "database.user": "debezium",
  "database.password": "debezium",
  "topic.prefix": "dbz",
  "database.include.list": "demo_finale,boutique",
  "snapshot.mode": "never"
}
```

> **Défi résolu :** MySQL 8.4 a supprimé `SHOW MASTER STATUS` utilisé par Debezium.  
> Solution : `"snapshot.mode": "never"` — Debezium lit directement les binary logs sans exécuter cette commande obsolète.

---

## Configuration HDFS Sink

```json
{
  "connector.class": "io.confluent.connect.hdfs.HdfsSinkConnector",
  "topics": "dbz.demo_finale.succes,dbz.boutique.ventes",
  "hdfs.url": "hdfs://namenode:9000",
  "flush.size": "3",
  "format.class": "io.confluent.connect.hdfs.json.JsonFormat",
  "value.converter.schemas.enable": "false"
}
```

Chaque `INSERT` dans MySQL génère automatiquement un fichier JSON dans HDFS après accumulation de 3 messages.

---

## Scripts PySpark

### Lancer les manipulations batch

```bash
spark-submit --driver-memory 512m /opt/spark-jobs/manipulation1_lecture.py
spark-submit --driver-memory 512m /opt/spark-jobs/manipulation2_sql.py
spark-submit --driver-memory 512m /opt/spark-jobs/manipulation3_agregation.py
```

| Script | Description |
|---|---|
| `manipulation1_lecture.py` | Lecture et exploration des fichiers JSON HDFS |
| `manipulation2_sql.py` | Requêtes Spark SQL sur vue temporaire |
| `manipulation3_agregation.py` | Nettoyage, agrégation et écriture dans HDFS |
| `spark_streaming_kafka.py` | Lecture Kafka en temps réel (micro-batch 5s) |

### Résultats Spark SQL (manipulation2)

```sql
-- Requête 1 : toutes les entrées valides triées
SELECT * FROM succes WHERE id IS NOT NULL ORDER BY id

-- Requête 2 : distribution par statut
SELECT status, COUNT(*) FROM succes GROUP BY status

-- Requête 3 : filtrer les enregistrements avec nom
SELECT * FROM succes WHERE nom IS NOT NULL
```

### Métriques post-agrégation (manipulation3)

| Métrique | Valeur |
|---|---|
| Total enregistrements | 13 |
| IDs uniques | 12 |
| Avec nom renseigné | 11 |
| Fichier de sortie | `/spark-output/succes_clean/part-00000-...json` |

---

## Réplication MySQL Master → Slave

```sql
-- Vérifier sur le Master
SHOW BINARY LOG STATUS;

-- Vérifier sur le Slave
SHOW REPLICA STATUS\G;
-- Replica_IO_Running: Yes
-- Replica_SQL_Running: Yes
```

---

## Fichiers de configuration

| Fichier | Rôle |
|---|---|
| `docker-compose.yml` | Orchestration de tous les services |
| `hadoop.env` | Variables d'environnement Hadoop |
| `connector.json` | Connecteur Debezium MySQL CDC |
| `hdfs-sink.json` | Connecteur HDFS Sink Confluent |
| `hue.ini` | Configuration interface Hue |
| `manipulation1_lecture.py` | PySpark — Lecture HDFS |
| `manipulation2_sql.py` | PySpark — Spark SQL |
| `manipulation3_agregation.py` | PySpark — Agrégation + écriture |
| `spark_streaming_kafka.py` | PySpark Streaming — Kafka temps réel |

---

## Auteur

**NGADJUI TOUKO Ryan** — IL4 / 3IL 4  
IUC — Institut Universitaire de la Côte, Douala, Cameroun  
[github.com/Big-Ryan](https://github.com/Big-Ryan) · [ryanisrald@gmail.com](mailto:ryanisrald@gmail.com)
