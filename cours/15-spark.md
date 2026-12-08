# 15 — Spark : le successeur de MapReduce

> [← Précédent](14-de-hadoop-au-modern.md) · [Sommaire](../README.md) · [Suivant →](16-stockage-et-parquet.md)

Spark est né en 2009 à Berkeley, publié en 2010, devenu Apache en 2014 : c'est
**le** moteur de calcul batch de référence. Il reprend l'idée de MapReduce
(distribuer un traitement sur des partitions) et en retire les deux limites :
une seule passe, et le disque à chaque étape.

## Ce que Spark change par rapport à MapReduce

| | MapReduce | Spark |
|---|---|---|
| Forme du calcul | 1 Map + 1 Reduce | **DAG** de N étapes (jointures, tris, agrégations) |
| Étape intermédiaire | toujours sur disque (HDFS) | en **mémoire**, disque seulement pendant le shuffle |
| API | Java, Streaming | Python, Scala, SQL, R ; DataFrame |
| SQL | via Hive → MapReduce | **Spark SQL**, planificateur propre |
| Itérations (ML) | relire le disque à chaque passe | `cache()` : garder en mémoire |
| Latence d'un petit job | 30 s à plusieurs minutes | sous la seconde à quelques secondes |
| Tolérance aux pannes | relancer la tâche, relire le disque | **recalculer par lignage** (lineage) |

C'est le dernier point qui explique le reste : Spark n'a pas besoin de
répliquer les résultats intermédiaires, car il sait **comment les recalculer**.
Le RDD (Resilient Distributed Dataset) retient la recette, pas le plat.

## Architecture d'exécution

```
        ┌──────────────┐
        │   DRIVER     │  votre programme ; construit le plan, demande des
        │ SparkSession │  ressources, distribue les tâches
        └──────┬───────┘
               │  (cluster manager : Kubernetes, YARN, Databricks, standalone)
     ┌─────────┴─────────┐
     ▼                   ▼
┌──────────┐        ┌──────────┐
│ EXECUTOR │        │ EXECUTOR │   JVM avec des cœurs et de la mémoire
│ task task│  ...   │ task task│   exécute les tâches, garde le cache
└──────────┘        └──────────┘
     ▲                   ▲
     └──── lit/écrit ────┴──► S3 / HDFS / Parquet (stockage externe)
```

Le vocabulaire à connaître :

| Terme | Définition |
|---|---|
| **Driver** | le processus qui exécute votre `main()` et le planificateur |
| **Executor** | processus de calcul sur un nœud ; contient des *slots* (cœurs) |
| **Job** | déclenché par une **action** (`count`, `write`, `show`) |
| **Stage** | portion du DAG séparée par un **shuffle** |
| **Task** | une partition traitée par un cœur ; l'unité réellement exécutée |
| **Partition** | tranche de données (≈ un split HDFS, mais choisi par vous) |

Un stage = « tout ce qui peut se faire sans mélanger les données ». Dès qu'il
faut regrouper par clé, Spark insère une **barrière de shuffle** et coupe le DAG.

## Paresse : transformations et actions

Spark ne calcule rien à la définition du programme. Il accumule des
**transformations** et attend une **action**.

| Transformations (paresseuses) | Actions (déclenchent) |
|---|---|
| `select`, `filter`, `withColumn`, `join`, `groupBy`, `repartition` | `count`, `collect`, `show`, `write`, `first`, `take` |

C'est pour cela qu'une erreur de type peut n'apparaître qu'au moment du
`write` : le plan est construit, puis optimisé, puis exécuté.

## Les trois API

| API | Depuis | Usage |
|---|---|---|
| **RDD** | 1.0 | bas niveau, objets Python, pas d'optimisation |
| **DataFrame** | 1.3 | schéma, colonnes, optimisé par Catalyst — **le standard** |
| **Spark SQL** | 1.3 | mêmes données, requêtes SQL ; excellent pour les analystes |

Les trois se mélangent : un DataFrame peut devenir une vue SQL, et l'inverse.

## Le même TP02, en PySpark

Le TP02 comptait les requêtes par jour avec deux scripts Python et un job
Streaming. Voici l'équivalent complet :

```python
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = SparkSession.builder.appName("nasa-par-jour").getOrCreate()

logs = spark.read.text("/data/NASA_access_log_Jul95")   # une colonne "value"

par_jour = (
    logs
    .where(F.col("value").rlike(r"\[\d{2}/[A-Za-z]{3}/\d{4}:"))
    .withColumn("jour", F.regexp_extract(
        "value", r"\[(\d{2}/[A-Za-z]{3}/\d{4}):", 1))
    .groupBy("jour")
    .agg(F.count("*").alias("requetes"))
    .orderBy("jour")
)

par_jour.show(28, truncate=False)
par_jour.write.mode("overwrite").parquet("/data/marts/par_jour")
```

Trois lignes utiles de plus :

```python
par_jour.explain()          # le plan physique : chercher "Exchange" (shuffle)
par_jour.count()            # une action : déclenche réellement le calcul
par_jour.cache()            # garder en mémoire si réutilisé plusieurs fois
```

Le résultat doit être **exactement** celui du TP02 : 28 lignes, un total de
1 891 714 requêtes, minimum 27 121 (28 juillet) et maximum 134 203 (13 juillet).
Si les chiffres diffèrent, c'est le filtre ou la regex qui a changé — pas le
moteur. **La validation croisée reste la même méthode.**

La même chose en SQL, sans changer de moteur :

```python
logs.createOrReplaceTempView("logs")

spark.sql(r"""
    SELECT regexp_extract(value, '\[(\d{2}/[A-Za-z]{3}/\d{4}):', 1) AS jour,
           count(*) AS requetes
    FROM logs
    WHERE value RLIKE '\[\d{2}/[A-Za-z]{3}/\d{4}:'
    GROUP BY jour
    ORDER BY jour
""").show()
```

La chaîne est **brute** (`r"""…"""`) : sans le `r`, Python interpréterait
les `\d` avant de les transmettre à Spark.

## Le shuffle, encore et toujours

C'est **le** point de continuité avec MapReduce, et **la** source de lenteur.

`groupBy("jour")` demande que toutes les lignes d'un même jour se retrouvent
dans la même partition. Spark exécute donc un **`Exchange hashpartitioning`** :
chaque tâche écrit ses données sur disque, regroupées par hash de clé, puis les
tâches suivantes les relisent. Ce n'est pas un détail d'implémentation : c'est
un coût réseau et disque proportionnel au volume **entier**, pas au résultat.

Les leviers, dans l'ordre d'utilité :

| Levier | Effet |
|---|---|
| **filtrer tôt** (`where` avant `groupBy`) | moins de lignes à mélanger |
| **projeter tôt** (`select` des colonnes utiles) | moins d'octets sur le réseau |
| `spark.sql.shuffle.partitions` | 200 par défaut : trop pour 10 Mo, peu pour 1 To |
| **AQE** (`adaptive.enabled`, actif par défaut) | fusionne les partitions trop petites après le shuffle |
| **broadcast join** (`F.broadcast(petite_table)`) | évite le shuffle de la grande table |
| **traiter le skew** (salage de clé) | une clé géante ne bloque plus un seul cœur |
| `repartition(n, "jour")` | fixer le partitionnement pour l'écriture |

Le cas typique de production : 99 % des lignes dans 3 clés, 1 % réparti sur un
million. Sans salage, 3 tâches font tout le travail et les autres attendent.
C'est exactement le problème du **Partitioner** vu au chapitre 06.

## Écrire : le format compte plus que le moteur

```python
(par_jour.write
   .mode("overwrite")
   .partitionBy("annee", "mois")
   .parquet("/data/marts/par_jour"))
```

- `.parquet` plutôt que `.csv` : colonnes, compression, statistiques.
- `.partitionBy(...)` : les filtres sur ces colonnes ne lisent que les bons
  dossiers (*partition pruning*).
- `mode("overwrite")` **seul efface tout le dossier**. Pour ne remplacer que
  les partitions réécrites — et donc rendre le job **idempotent**, comme
  `--mode upsert` au TP04 — il faut l'activer explicitement :

  ```python
  spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
  ```

  Sur une table cataloguée, l'équivalent est `insertInto` avec
  `overwrite=True`, ou `overwritePartitions()` dans le cas d'un flux.

## Où Spark tourne aujourd'hui

| Mode | Commande / service | Quand |
|---|---|---|
| local | `spark-submit --master 'local[*]'` | développement, tests |
| Kubernetes | opérateur Spark, `--master k8s://...` | plateforme interne |
| managé | EMR, Dataproc, Databricks, Fabric, Synapse | le cas le plus fréquent |
| serverless | EMR Serverless, Dataproc Serverless | jobs ponctuels, zéro cluster à gérer |
| notebook | Databricks, Jupyter, Zeppelin | exploration |

Le code est **le même** dans les cinq cas ; seuls le *cluster manager* et les
chemins de stockage changent. C'est l'avantage d'avoir découplé stockage et
calcul : le même script lit `s3://`, `gs://` ou `hdfs://`.

## MapReduce → Spark, terme à terme

| MapReduce | Spark |
|---|---|
| `Mapper.map()` | `select` / `withColumn` / `flatMap` |
| `Reducer.reduce()` | `groupBy(...).agg(...)` |
| Combiner | agrégation partielle automatique avant le shuffle |
| Partitioner | `repartition(col)` / hash par défaut |
| `job.setNumReduceTasks(n)` | `spark.sql.shuffle.partitions` |
| `OutputFormat` | `write.format("parquet")` |
| compteurs | métriques de stage, `spark.sparkContext.statusTracker` |
| `-files` du Streaming | `spark-submit --py-files` |
| `hadoop jar` | `spark-submit` |

## À retenir

1. Spark = **DAG en mémoire** au lieu d'une passe Map/Reduce sur disque.
2. Le **driver** planifie, les **executors** exécutent ; un **stage** est coupé
   par un **shuffle**, une **task** traite une **partition**.
3. Tout est **paresseux** jusqu'à une action (`show`, `count`, `write`).
4. Le **shuffle** reste le coût principal : filtrer tôt, projeter tôt, régler
   les partitions, surveiller le *skew*.
5. `DataFrame` et SQL sont **la même chose** ; Catalyst optimise les deux.
6. Un job Spark réutilise les **mêmes vérifications** que les TP : compteurs,
   sommes, comparaison à un résultat connu.
7. Le code ne change pas entre local, Kubernetes et managé — seul le
   stockage derrière change.

---

> [← Précédent](14-de-hadoop-au-modern.md) · [Sommaire](../README.md) · [Suivant →](16-stockage-et-parquet.md)
