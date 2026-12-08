# Cours Big Data — de Hadoop aux architectures modernes

Cours complet en deux parties, basé sur les TP01 à TP04 : journaux HTTP de la
NASA, stockage HDFS, calcul MapReduce, orchestration YARN, Hadoop Streaming et
interrogation MongoDB.

- **Partie 1 (chapitres 01–13)** : les concepts, à travers Hadoop, tels qu'ils
  ont été pratiqués dans les TP. C'est la base : blocs, réplication, shuffle,
  clé/valeur, tolérance aux pannes.
- **Partie 2 (chapitres 14–22)** : ce qui se fait réellement en production
  aujourd'hui — Spark, Parquet et stockage objet, lakehouse (Iceberg/Delta),
  entrepôts cloud, Airflow/dbt, Kafka et Flink, architecture et gouvernance.

Chaque chapitre est autonome mais suit l'ordre du parcours.

[![Pipeline Hadoop : NASA, HDFS, MapReduce, YARN et MongoDB](schemas/pipeline-hadoop.png)](schemas/pipeline-hadoop.svg)

## Partie 1 — Concepts et pratique avec Hadoop

| # | Chapitre | Contenu | TP |
|---|---|---|---|
| 01 | [Introduction : le fil rouge](cours/01-introduction.md) | chaîne complète, rôles de HDFS, MapReduce, YARN et MongoDB | tous |
| 02 | [Big Data et environnement](cours/02-big-data-environnement.md) | caractéristiques du Big Data, distribution, Docker, commandes `make` | tous |
| 03 | [HDFS : stockage distribué](cours/03-hdfs.md) | blocs, réplication, commandes, TP01 et TP03 | TP01, TP03 |
| 04 | [HDFS : composants internes](cours/04-hdfs-composants.md) | NameNode, DataNode, SecondaryNameNode, fsimage/edits, pipeline, HA, fédération | TP01, TP03 |
| 05 | [MapReduce : le calcul distribué](cours/05-mapreduce.md) | modèle clé/valeur, WordCount, shuffle, compteurs, sorties | TP01 |
| 06 | [MapReduce : composants internes](cours/06-mapreduce-composants.md) | InputFormat, splits, Combiner, Partitioner, shuffle détaillé, tolérance aux pannes | TP01, TP02 |
| 07 | [YARN : l'orchestration](cours/07-yarn.md) | ResourceManager, NodeManager, ApplicationMaster, conteneurs, schedulers, HA | TP01 |
| 08 | [Hadoop Streaming](cours/08-hadoop-streaming.md) | Mapper/Reducer Python, contrat stdin/stdout, cinq analyses du TP02 | TP02 |
| 09 | [MongoDB et NoSQL](cours/09-mongodb.md) | documents, JSONL, import, CRUD, index, agrégation | TP04 |
| 10 | [La chaîne complète TP02 → TP04](cours/10-chaine-complete.md) | `getmerge`, conversion Python, import, validation croisée | TP02, TP04 |
| 11 | [Synthèse et mémo](cours/11-synthese-memo.md) | qui fait quoi, commandes essentielles | tous |
| 12 | [Glossaire](cours/12-glossaire.md) | définitions Hadoop, HDFS, MapReduce, YARN, MongoDB | tous |
| 13 | [Questions de révision](cours/13-questions-revision.md) | questions corrigées et points à retenir | tous |

## Partie 2 — Les solutions modernes

| # | Chapitre | Contenu |
|---|---|---|
| 14 | [De Hadoop à la stack moderne](cours/14-de-hadoop-au-modern.md) | ce qui a changé, cinq douleurs de Hadoop, **tableau de correspondance** outil par outil |
| 15 | [Spark : le successeur de MapReduce](cours/15-spark.md) | driver/executors, DAG, lazy, shuffle, AQE, le TP02 en PySpark |
| 16 | [Stockage objet et formats colonnes](cours/16-stockage-et-parquet.md) | S3, Parquet, partitionnement — **mesures réelles** sur le jeu NASA (205 Mo → 5,6 Mo, 22 ms) |
| 17 | [Lakehouse : Iceberg, Delta, Hudi](cours/17-lakehouse.md) | ACID sur un lac, snapshots, `MERGE`, time travel, `OPTIMIZE` |
| 18 | [Entrepôts cloud et moteurs](cours/18-entrepots-cloud.md) | BigQuery, Snowflake, Databricks, Trino, DuckDB ; facturation au scan vs au calcul ; ELT |
| 19 | [Orchestration et qualité](cours/19-orchestration.md) | Airflow, Dagster, dbt, idempotence, tests de données |
| 20 | [Streaming : Kafka, Spark, Flink](cours/20-streaming.md) | partitions et offsets, watermark, exactly-once, CDC |
| 21 | [Architecture de production](cours/21-architecture-production.md) | couches, gouvernance, RGPD, FinOps, SLO, migration d'un cluster Hadoop |
| 22 | [Choisir et continuer](cours/22-choisir-et-continuer.md) | arbre de décision, parcours d'apprentissage, glossaire moderne, révisions |

## Comment utiliser ce cours

- Lire la **partie 1 dans l'ordre** : elle construit les concepts sur un cas
  réel et vérifiable.
- Puis la **partie 2**, qui reprend le même jeu de données à chaque chapitre :
  la comparaison avec les TP est directe (mêmes chiffres attendus).
- Chaque chapitre commence par un rappel et se termine par « À retenir ».
- Les commandes de la partie 1 sont celles réellement utilisées dans
  l'environnement Docker du projet (Hadoop 3.5.0 et MongoDB 8.0) ; celles de la
  partie 2 sont des exemples de production, exécutables hors du projet.
- Les schémas sont dans [`schemas/`](schemas/) ; chaque image du cours est
  cliquable vers sa version SVG.

## Structure du dépôt

```
README.md                  ce sommaire
cours/                     le cours découpé en chapitres
  01-introduction.md
  ...
  13-questions-revision.md   fin de la partie 1
  14-de-hadoop-au-modern.md  début de la partie 2
  ...
  22-choisir-et-continuer.md
schemas/                   les schémas PNG et SVG
```

## Environnement des TP

| Conteneur | Contenu | Commande |
|---|---|---|
| `tp-hadoop` | HDFS, YARN, MapReduce, Python 3 | `make hadoop-up`, `make hadoop-shell` |
| `tp04-mongo` | MongoDB 8.0, `mongosh`, `mongoimport` | `make up`, `make shell` |

Interfaces : NameNode <http://localhost:9870>, ResourceManager
<http://localhost:8088>, MongoDB sur `mongodb://127.0.0.1:27017`.

## Source

Cours rédigé à partir des énoncés TP01–TP04 (Pr AISSA Mohamed Khalil, ISMAGI,
2026–2027), des scripts du projet et des réponses du TP04. La partie 2 compare
ces acquis aux outils utilisés en production aujourd'hui.
