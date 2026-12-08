# 14 — De Hadoop à la stack moderne

> [← Précédent](13-questions-revision.md) · [Sommaire](../README.md) · [Suivant →](15-spark.md)

Les treize chapitres précédents ont posé les **concepts** : blocs, réplication,
partitionnement, shuffle, clé/valeur, colocalisation des données et du calcul,
idempotence. Ces concepts n'ont pas disparu. Ce qui a changé, c'est **qui les
met en œuvre**, et à quel prix.

Ce chapitre explique pourquoi on ne monte plus guère de cluster Hadoop pour un
nouveau projet, ce qui l'a remplacé, et surtout **ce qui reste vrai** — car c'est
ce qui rend ce cours utile au-delà de Hadoop.

## Ce que Hadoop avait résolu

En 2006, les contraintes étaient brutales :

| Contrainte de l'époque | Réponse de Hadoop |
|---|---|
| un disque fait 1 To et tombe en panne souvent | répliquer 3 fois sur des disques bon marché |
| le réseau est lent (1 Gb/s) | **amener le calcul aux données** (MapReduce sur le nœud qui stocke) |
| la RAM est chère | écrire les étapes intermédiaires sur disque |
| une machine ne suffit pas | un cluster de centaines de serveurs, avec un maître (NameNode, ResourceManager) |
| les nœuds tombent | redémarrer la tâche ailleurs, sans intervention |

Hadoop a gagné parce qu'il rendait le **passage à l'échelle horizontal**
accessible avec du matériel grand public. C'est la bonne façon de lire les
TP01 à TP03 : ce ne sont pas des exercices sur un logiciel, ce sont des
exercices sur **ces cinq contraintes**.

## Ce qui a changé

Quatre basculements rendent l'architecture d'origine surdimensionnée pour la
plupart des besoins neufs.

**1. Le matériel a changé d'ordre de grandeur.** Un serveur de 2026 a des
centaines de Go de RAM, du NVMe à plusieurs Go/s et un réseau 25–100 Gb/s. La
raison d'écrire chaque étape intermédiaire sur disque a disparu : Spark garde
les données en mémoire et ne réécrit que pendant le shuffle.

**2. Le stockage s'est découplé du calcul.** Le stockage objet (S3, GCS, Azure
Blob, MinIO) est élastique, durable et facturé à l'usage. Plus besoin d'un
NameNode pour gérer un namespace : un *bucket* suffit. Conséquence majeure :
on peut **arrêter le calcul** sans perdre les données — impossible avec HDFS,
où les données vivent sur les disques des machines qui calculent.

```
Hadoop     :  [ DataNode + NodeManager ] x N     stockage et calcul dans le même serveur
              → pour scaler, on déplace des téraoctets

Moderne    :  [ stockage objet ]  ←→  [ calcul éphémère (conteneurs) ]
              → pour scaler, on démarre 30 conteneurs, puis on les éteint
```

**3. MapReduce a perdu la bataille du confort.** Un job MapReduce = une passe
Map, une passe Reduce, et c'est tout. Pour trois agrégations enchaînées, il faut
trois jobs et trois écritures disque. Spark exprime un **DAG** de plusieurs
étapes, avec tri, jointures, SQL et cache intermédiaire, dans un seul job.

**4. Le modèle de déploiement est devenu Kubernetes et le managé.** Personne ne
veut administrer un cluster à la main : on utilise un service managé (EMR,
Dataproc, Databricks, Fabric) ou des opérateurs Kubernetes.

## Les cinq douleurs de Hadoop en production

| Douleur | Détail | Ce qui l'a remplacé |
|---|---|---|
| **Administration lourde** | NameNode, JournalNodes, ZKFC, YARN, ZooKeeper, montées de version | service managé, ou plateforme lakehouse |
| **Modèle de calcul rigide** | une seule passe Map + Reduce ; pas de jointure simple | Spark (DAG), Flink, SQL distribué |
| **Stockage et calcul collés** | impossible de doubler le calcul sans doubler les disques | stockage objet + calcul élastique |
| **Petits fichiers** | 1 bloc = 1 fichier de 128 Mio ; des millions de petits fichiers tuent le NameNode | compaction, tables Iceberg/Delta |
| **Pas de SQL natif** | Hive traduit du SQL en MapReduce : lent et limité | Trino, BigQuery, Snowflake, Spark SQL |

À cela s'ajoute le coût : un cluster qui tourne la nuit pour rien coûte cher,
alors qu'un entrepôt serverless ne facture que les requêtes exécutées.

## Le tableau de correspondance

C'est le tableau à retenir de tout le chapitre : chaque brique vue dans les
TP01–TP04 a un successeur en production.

| Concept / outil Hadoop | Équivalent moderne | Remarque |
|---|---|---|
| **HDFS** | stockage objet : S3, GCS, ADLS, MinIO | plus de namespace à administrer |
| **NameNode** | catalogue de tables (REST Iceberg, Glue, Unity, HMS) | métadonnées, pas de blocs |
| **Bloc de 128 Mio** | fichier Parquet de 128–512 Mio | même logique : gros fichiers |
| **MapReduce** | **Spark**, Flink, SQL distribué | DAG au lieu d'une passe |
| **YARN** | Kubernetes, YARN managé, calcul serverless | conteneurs éphémères |
| **Hive** | Trino, Spark SQL, BigQuery, Snowflake | SQL réellement interactif |
| **HBase** | Cassandra, Bigtable, DynamoDB | base orientée colonnes/lignes |
| **Sqoop** | Fivetran, Airbyte, Kafka Connect, Debezium (CDC) | ingestion gérée |
| **Flume** | Fluent Bit, Vector, Kafka Connect | collecte de journaux |
| **Oozie** | **Airflow**, Dagster, Prefect | orchestration par DAG |
| **Pig** | DataFrame PySpark, dbt, SQL | un langage de haut niveau |
| **ZooKeeper** | KRaft (Kafka), etcd (Kubernetes) | coordination intégrée |
| **Job MapReduce** | job Spark, modèle dbt, requête SQL | même intention |
| **`fsck`, `dfsadmin -report`** | `DESCRIBE EXTENDED`, `SHOW STATS`, `OPTIMIZE` | vérifier l'état de la table |

> **Hadoop n'est pas mort.** Des banques, opérateurs télécom et administrations
> font toujours tourner des clusters HDFS/YARN, souvent avec Spark par-dessus.
> Ce qui a disparu, c'est **Hadoop comme choix par défaut** pour un projet neuf.

## La stack moderne en six couches

```
┌──────────────────────────────────────────────────────────────────────┐
│ 5. Restitution       Metabase, Superset, Looker, notebooks, API      │
├──────────────────────────────────────────────────────────────────────┤
│ 4. Transformation    dbt, Spark, SQL ; qualité de données            │
│    & orchestration   Airflow, Dagster, Prefect                       │
├──────────────────────────────────────────────────────────────────────┤
│ 3. Moteur de calcul  Spark, Trino, BigQuery, Snowflake, DuckDB, Flink│
├──────────────────────────────────────────────────────────────────────┤
│ 2. Tables & catalogue Iceberg, Delta Lake, Hudi + catalogue           │
├──────────────────────────────────────────────────────────────────────┤
│ 1. Stockage          S3 / GCS / ADLS (fichiers Parquet)               │
├──────────────────────────────────────────────────────────────────────┤
│ 0. Ingestion         Kafka, Debezium, Airbyte, Fivetran, fichiers     │
└──────────────────────────────────────────────────────────────────────┘
```

Les chapitres 15 à 21 suivent cet ordre, du moteur de calcul vers
l'architecture complète. Chaque chapitre reprend l'analyse des journaux NASA
pour que la comparaison avec les TP soit directe : **même donnée, même
question, autre outil.**

## Les idées de Hadoop qui survivent partout

| Idée apprise | Où on la retrouve aujourd'hui |
|---|---|
| découper en **partitions** pour paralléliser | partitions Spark, `PARTITION BY` des tables |
| **amener le calcul aux données** | prédicats poussés dans le stockage, *predicate pushdown* |
| **répliquer** pour tolérer la panne | réplication du stockage objet (3 zones) |
| **shuffle** = le coût caché | `exchange` Spark, `GROUP BY` distribué |
| **schéma à la lecture** | Parquet, JSON, `schema_on_read` |
| **idempotence** (`upsert`) | `MERGE INTO`, `mode("overwrite")` partitionné |
| **surveiller les compteurs** | métriques de job, tests de données, lignage |
| **petits fichiers = problème** | compaction, `OPTIMIZE`, `rewrite_data_files` |

C'est la raison d'être de ce cours : **le vocabulaire change, les problèmes
restent les mêmes.** Qui comprend le shuffle dans MapReduce comprend pourquoi
une jointure Spark coûte cher.

## À retenir

1. Hadoop reste la **référence pédagogique** : il rend visibles les contraintes
   que les outils modernes cachent.
2. Le basculement décisif est **stockage découplé du calcul** : stockage objet
   d'un côté, calcul éphémère de l'autre.
3. **MapReduce → Spark** (DAG, mémoire), **Hive → SQL distribué**,
   **YARN → Kubernetes ou managé**, **HDFS → S3**, **Oozie → Airflow**.
4. Le **tableau de correspondance** ci-dessus est le pont entre les deux
   parties du cours.
5. Chaque chapitre suivant réutilise le jeu NASA pour comparer à l'identique.

---

> [← Précédent](13-questions-revision.md) · [Sommaire](../README.md) · [Suivant →](15-spark.md)
