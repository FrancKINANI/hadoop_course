# 20 — Streaming : Kafka, Spark et Flink

> [← Précédent](19-orchestration.md) · [Sommaire](../README.md) · [Suivant →](21-architecture-production.md)

Jusqu'ici, tout était **batch** : on traite un fichier complet, une fois. Les
TP01 à TP04 sont du batch. Le streaming traite les événements **au fur et à
mesure** qu'ils arrivent, en continu.

Ce chapitre explique quand cela vaut son coût (élevé), et comment les trois
briques s'articulent : un **journal** (Kafka), un **moteur** (Spark ou Flink),
une **table** (chapitre 17).

## Batch, micro-batch, streaming

| Mode | Latence typique | Complexité | Usage |
|---|---|---|---|
| **batch** (Spark, dbt, SQL) | minutes à heures | faible | rapports, agrégats journaliers |
| **micro-batch** (Spark Structured Streaming) | 100 ms à quelques secondes | moyenne | la majorité des « temps réel » |
| **streaming vrai** (Flink, Kafka Streams) | millisecondes | élevée | alertes, fraude, tarification |

Une nuance à garder en tête : dans 80 % des projets dits « temps réel », un
batch de 5 minutes suffit, coûte dix fois moins cher et se débogue beaucoup
plus facilement. **Le streaming est une contrainte de latence, pas un signe de
maturité.**

## Kafka : le journal distribué

Kafka ne « distribue pas des messages » : il tient un **journal** durable,
append-only, que plusieurs lecteurs peuvent parcourir indépendamment.

```
 topic "nasa.acces" (3 partitions)

 partition 0 : [0][1][2][3][4][5][6] ...   ← append, jamais modifié
 partition 1 : [0][1][2][3] ...
 partition 2 : [0][1][2][3][4] ...

 un offset = la position d'un message ; un consommateur retient le sien
```

| Concept | Définition | Conséquence |
|---|---|---|
| **topic** | flux nommé | unité de rétention et de droits |
| **partition** | sous-flux ordonné | **l'unité de parallélisme** |
| **offset** | position d'un message | rejouer = repositionner l'offset |
| **consumer group** | consommateurs qui se partagent les partitions | 1 partition → 1 consommateur à la fois |
| **rétention** | durée/taille de conservation | on peut **relire** le passé (contrairement à une file classique) |
| **clé de message** | détermine la partition (hash) | l'ordre n'est garanti **que par partition** |

Les deux propriétés qui changent la conception :

1. **L'ordre est garanti par partition, pas par topic.** Si l'ordre des
   événements d'un même utilisateur compte, il faut la même clé (ex. l'IP).
2. **Le journal est rejouable.** Corriger un bug de traitement, c'est
   repositionner les consommateurs et relancer ; la donnée est toujours là.

Depuis Kafka 4, **ZooKeeper a disparu** : les métadonnées sont gérées par le
protocole **KRaft**, intégré. Un composant de moins à administrer — même
mouvement que Hadoop vers Kubernetes.

## Spark Structured Streaming

On écrit le même DataFrame qu'en batch, et on remplace `read` par `readStream`
et `write` par `writeStream`. C'est l'intérêt principal : **un seul modèle
mental** pour les deux mondes.

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("nasa-flux").getOrCreate()

flux = (spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "nasa.acces")
        .option("startingOffsets", "latest")
        .load())

lignes = flux.selectExpr("CAST(value AS STRING) AS ligne")

par_minute = (
    lignes
    .withColumn("quand", F.to_timestamp(
        F.regexp_extract("ligne",
                         r"\[(\d{2}/[A-Za-z]{3}/\d{4}:\d{2}:\d{2}:\d{2})", 1),
        "dd/MMM/yyyy:HH:mm:ss"))
    .where(F.col("quand").isNotNull())
    .withWatermark("quand", "2 minutes")
    .groupBy(F.window("quand", "1 minute").alias("fenetre"))
    .count()
)

requete = (par_minute.writeStream
           .format("parquet")
           .option("path", "s3://gold/nasa/par_minute")
           .option("checkpointLocation", "s3://gold/_checkpoints/par_minute")
           .outputMode("append")
           .trigger(processingTime="30 seconds")
           .start())

requete.awaitTermination()
```

Les quatre notions indispensables :

| Notion | Rôle | Sans elle |
|---|---|---|
| **checkpoint** | où j'en suis (offsets + état) | reprise impossible, doublons |
| **watermark** | jusqu'où j'accepte les événements en retard | état qui grossit sans fin |
| **output mode** | `append`, `update`, `complete` | écritures incohérentes |
| **trigger** | fréquence des micro-batchs | latence non maîtrisée |

- Le **watermark** est la réponse au problème du temps : les journaux arrivent
  en désordre. On déclare « j'attends encore 2 minutes les retardataires » ;
  au-delà, l'événement est ignoré pour l'agrégat (mais peut être conservé brut).
- Le **checkpoint** doit être sur un stockage durable et **unique par
  requête** : le réutiliser entre deux requêtes différentes provoque des
  erreurs difficiles à diagnostiquer.
- `outputMode("append")` avec agrégation exige un watermark : sans lui, Spark
  ne sait pas quand une fenêtre est terminée.

## Flink : le streaming « vrai »

| | Spark Structured Streaming | Flink |
|---|---|---|
| Modèle | micro-batch (≈ 100 ms min) | événement par événement |
| État | géré par le moteur, en mémoire/disque | état de première classe, *savepoints* |
| Temps | *processing time* et *event time* | *event time* natif, watermarks avancés |
| SQL | Spark SQL | Flink SQL (très complet) |
| Force | unifier batch et streaming | latence et état à grande échelle |
| Depuis 2.0 | — | état **découplé du calcul** (stockage distant) |

Choisir : Spark si l'équipe fait déjà du batch Spark et que 1 s suffit ;
Flink si la latence doit être de quelques dizaines de millisecondes ou si
l'état est énorme (sessions de plusieurs jours, jointures de flux).

## Les garanties de livraison

C'est le sujet qui distingue un prototype d'un système de production.

| Garantie | Signification | Risque |
|---|---|---|
| **at-most-once** | 0 ou 1 fois | perte silencieuse |
| **at-least-once** | 1 fois ou plus | **doublons** |
| **exactly-once** | exactement 1 fois | coût, restrictions |

Trois précisions qui évitent bien des malentendus :

1. **« Exactly-once » est toujours une affaire de bout en bout** : le moteur
   peut garantir un offset traité une fois, mais si le *sink* n'est pas
   transactionnel ou idempotent, le doublon apparaît à l'écriture.
2. La solution la plus robuste n'est pas magique : **rendre l'écriture
   idempotente** (clé unique, `MERGE`, `upsert`). C'est le `--mode upsert` du
   TP04, appliqué à un flux.
3. Kafka propose des **transactions** (`read_committed`) ; Iceberg et Delta
   proposent des commits atomiques. Ces deux briques permettent un vrai
   exactly-once Kafka → table.

## L'architecture de référence

```
 sources                 journal              moteur                 table
┌──────────┐          ┌──────────┐        ┌────────────┐        ┌──────────┐
│ serveurs │          │          │        │  Spark     │        │ Iceberg  │
│ web logs ├─produce─►│  Kafka   ├───────►│  ou Flink  ├───────►│ /Delta   │
│ bases    │          │ (topic)  │        │  (fenêtres)│        │ (S3)     │
│ (CDC)    │          │          │        │            │        │          │
└──────────┘          └──────────┘        └────────────┘        └────┬─────┘
                                                                     │
                                                        ┌────────────▼──────┐
                                                        │ BI / alerting     │
                                                        └───────────────────┘
```

Les composants annexes, à connaître de nom :

| Besoin | Outil |
|---|---|
| capturer les changements d'une base (CDC) | **Debezium**, Kafka Connect |
| valider les schémas de messages | Schema Registry (Avro/Protobuf) |
| router/transformer sans coder | Kafka Connect, ksqlDB |
| alertes temps réel | Flink + sink (Slack, PagerDuty, Redis) |
| stockage basse latence pour dashboards | ClickHouse, Druid, Pinot |

## Ce que le streaming change (et ce qu'il ne change pas)

| Change | Ne change pas |
|---|---|
| le temps devient une dimension : fenêtres, watermark | les concepts : partition, clé, agrégat, shuffle |
| l'état doit être sauvegardé et versionné | la vérification : compteurs, sommes, idempotence |
| les pannes sont normales, pas exceptionnelles | la nécessité de tester sur un extrait |
| le coût est continu (ça tourne 24 h/24) | la règle « filtrer tôt, projeter tôt » |

## À retenir

1. **Streaming = contrainte de latence**, pas objectif en soi ; le batch suffit
   le plus souvent.
2. **Kafka** = journal ordonné **par partition**, rejouable, avec consumer
   groups ; depuis la 4.x, **KRaft** remplace ZooKeeper.
3. **Spark Structured Streaming** = même API que le batch ; **checkpoint** et
   **watermark** sont obligatoires pour un usage sérieux.
4. **Flink** = streaming événement par événement, état natif, latence minimale.
5. **Exactly-once de bout en bout** exige un *sink* transactionnel ou
   **idempotent** : c'est encore l'idempotence qui sauve.
6. Le pattern de production : **sources → Kafka → moteur → table Iceberg/Delta
   → BI**, avec CDC (Debezium) pour les bases.

---

> [← Précédent](19-orchestration.md) · [Sommaire](../README.md) · [Suivant →](21-architecture-production.md)
