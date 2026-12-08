# 22 — Choisir, approfondir, continuer

> [← Précédent](21-architecture-production.md) · [Sommaire](../README.md)

Ce dernier chapitre ne présente pas de nouvel outil. Il répond à trois
questions pratiques : **quel outil pour quel besoin**, **dans quel ordre
apprendre**, et **que faire demain** avec ce qui a été appris.

## Quel outil pour quel besoin

| Besoin | Réponse raisonnable | À éviter |
|---|---|---|
| Analyser 200 Mo de journaux sur son poste | DuckDB, Polars, pandas | monter un cluster |
| Transformer des données dans un entrepôt | dbt + SQL | écrire du Java |
| Batch distribué de plusieurs To, avec ML | Spark (Databricks, EMR, Dataproc) | MapReduce |
| SQL interactif multi-sources | Trino / Athena | exporter dans Excel |
| Table modifiable, versionnée, sur un lac | Iceberg ou Delta Lake | dossier de Parquet géré à la main |
| Tableaux de bord métier | Metabase, Superset, Looker | notebooks partagés par e-mail |
| Pipeline nocturne avec dépendances | Airflow ou Dagster | `cron` + scripts |
| Événements à la seconde | Flink (ou Spark SS si 1 s suffit) | micro-batch de 10 min présenté comme « temps réel » |
| Base opérationnelle (OLTP) | Postgres, MySQL, DynamoDB | entrepôt analytique |
| Recherche plein texte / logs | Elasticsearch, OpenSearch, Loki | Parquet + `grep` |

## Les dix questions avant de choisir

1. **Quel volume** aujourd'hui, et dans deux ans ? (200 Mo ≠ 200 To)
2. **Quelle latence** est réellement nécessaire ? (minutes suffisent souvent)
3. **Qui administre** la plateforme, et avec quel temps disponible ?
4. **Où sont les données** déjà, et a-t-on le droit de les déplacer ?
5. **Quelle équipe** : plutôt SQL, plutôt Python, plutôt Java ?
6. **Quel budget** : fixe (serveurs) ou variable (à l'usage) ?
7. **Quelles contraintes** légales : souveraineté, RGPD, secteur régulé ?
8. **Combien de sources** et de formats à réunir ?
9. **Qui consomme** le résultat : analystes, API, modèles ML ?
10. **Comment saura-t-on que c'est faux ?** (tests, SLO, comparaison)

La question 10 est celle que le cours a martelée du TP01 au TP04 : **un
résultat non vérifié n'est pas un résultat.**

## Comparaison d'ensemble

| Brique | Hadoop (2010) | Moderne (2026) | Ce qui n'a pas changé |
|---|---|---|---|
| stockage | HDFS | S3 / GCS / ADLS | gros fichiers, pas de petits |
| métadonnées | NameNode | catalogue + snapshots | namespace et schéma |
| format | texte, SequenceFile | **Parquet**, Avro | écrire une fois, lire souvent |
| calcul batch | MapReduce | **Spark**, SQL | partition + shuffle |
| ressources | YARN | Kubernetes, serverless | conteneurs, files d'attente |
| SQL | Hive | Trino, BigQuery, dbt | `GROUP BY` |
| ingestion | Sqoop, Flume | Kafka, Airbyte, Debezium | idempotence |
| orchestration | Oozie, cron | Airflow, Dagster | DAG |
| temps réel | Storm | Flink, Spark SS | fenêtres, état |
| exploitation | `jps`, logs | observabilité, SLO, FinOps | savoir si ça marche |

## Le parcours d'apprentissage

L'ordre compte : chaque étape suppose la précédente.

**Étape 1 — SQL vraiment solide (2–4 semaines).** Jointures, agrégations,
fenêtres (`OVER`, `ROW_NUMBER`, `LAG`), CTE, `EXPLAIN`. C'est 80 % du travail
quotidien d'un data engineer, tous outils confondus.

**Étape 2 — Un moteur de fichiers (2–3 semaines).** Prendre le jeu NASA,
produire du Parquet, interroger avec DuckDB puis avec Spark. Comprendre le
partitionnement, le shuffle, `explain()`. **Refaire les cinq analyses du
TP02** et retrouver les mêmes chiffres.

**Étape 3 — Modélisation et qualité (3–4 semaines).** Structurer bronze /
silver / gold, écrire des modèles dbt, des tests, un DAG Airflow qui les
enchaîne. Introduire volontairement une erreur et vérifier qu'un test la
détecte.

**Étape 4 — Un système complet (4–6 semaines).** Ingestion (Airbyte ou un
producteur Kafka), transformation, table Iceberg, tableau de bord, alerting,
documentation du lignage. C'est le projet qui fait la différence en entretien.

Ce qu'il n'est **pas** nécessaire d'apprendre en premier : administrer un
cluster Hadoop, écrire des UDF Java, configurer un NameNode en haute
disponibilité. Ce sont des compétences de maintenance d'un existant, pas
d'entrée dans le métier.

## Trois projets pour ancrer le cours

| Projet | Ce qu'il exerce | Livrable |
|---|---|---|
| **NASA en trois versions** | même question en MapReduce/Streaming, en SQL DuckDB, en Spark | tableau comparatif : temps, lignes de code, chiffres |
| **Pipeline orchestré** | Airflow + dbt + tests + rejeu | DAG qui échoue proprement et se répare |
| **Flux temps réel** | Kafka + Spark SS + fenêtres + watermark | compteur par minute avec alerte sur pic |

## Glossaire de la partie 2

| Terme | Définition |
|---|---|
| **AQE** | *Adaptive Query Execution* : Spark ajuste le plan après le shuffle |
| **Bronze / silver / gold** | couches brute / nettoyée / agrégée d'un lakehouse |
| **Catalog** | service qui associe un nom de table à son emplacement et son schéma |
| **CDC** | *Change Data Capture* : capter les modifications d'une base |
| **Checkpoint** | point de reprise d'un flux (offsets + état) |
| **DAG** | graphe orienté acyclique de tâches (Airflow) ou d'étapes (Spark) |
| **Data lake** | stockage de fichiers bruts, sans schéma imposé |
| **Data warehouse** | entrepôt structuré, schéma en étoile, SQL |
| **dbt** | outil de transformation SQL versionné avec tests et lignage |
| **Driver** | processus qui planifie un job Spark |
| **ELT** | extraire, charger, transformer (dans l'entrepôt) |
| **Egress** | coût de sortie des données d'un cloud |
| **Executor** | processus Spark qui exécute les tâches |
| **Exactly-once** | garantie de traitement unique, de bout en bout |
| **Iceberg / Delta / Hudi** | formats de table ACID au-dessus de Parquet |
| **Idempotent** | rejouable sans changer le résultat |
| **KRaft** | protocole de métadonnées Kafka, remplace ZooKeeper |
| **Lakehouse** | lac + garanties d'entrepôt (ACID, schéma, version) |
| **MPP** | *Massively Parallel Processing* : exécution sur N nœuds |
| **Parquet** | format colonne, compressé, avec statistiques |
| **Partition pruning** | ne lire que les partitions utiles à la requête |
| **Predicate pushdown** | déléguer le filtre au stockage |
| **Pushdown** | faire exécuter une opération le plus près des données possible |
| **RDD** | structure distribuée de Spark, API bas niveau |
| **Serverless** | pas de cluster à gérer ; facturation à l'usage |
| **SLO** | objectif de niveau de service (fraîcheur, latence, exactitude) |
| **Snapshot** | état versionné d'une table à un instant donné |
| **Structured Streaming** | API de flux de Spark |
| **Task / Stage** | unité d'exécution / portion de DAG entre deux shuffles |
| **Time travel** | relire une table dans un état antérieur |
| **Watermark** | seuil au-delà duquel un événement en retard est ignoré |
| **Z-order / clustering** | organiser physiquement les fichiers pour sauter des blocs |

## Questions de révision

**1. Pourquoi Hadoop n'est-il plus le choix par défaut ?**
Parce que le stockage s'est découplé du calcul (stockage objet), que la RAM et
le NVMe ont rendu le disque intermédiaire inutile, que Spark exprime un DAG
entier et que Kubernetes/managé a remplacé l'administration d'un cluster.

**2. Quel est l'équivalent moderne de chaque brique Hadoop ?**
S3 ↔ HDFS, catalogue ↔ NameNode, Spark ↔ MapReduce, Kubernetes ↔ YARN,
Trino/BigQuery ↔ Hive, Airflow ↔ Oozie, Kafka Airbyte ↔ Sqoop/Flume.

**3. Pourquoi Parquet est-il plus rapide que CSV ?**
Lecture par colonne (projection), compression par colonne, statistiques par
bloc permettant de sauter des données, types natifs sans conversion.

**4. Pourquoi éviter les petits fichiers ?**
Chaque fichier coûte une entrée de métadonnées (HDFS) ou une requête HTTP et un
surcoût d'ouverture (stockage objet) : le temps se perd en organisation, pas en
lecture.

**5. Qu'apporte un format de table par rapport à un dossier Parquet ?**
ACID, snapshots et time travel, `MERGE`, évolution de schéma, partitionnement
caché, statistiques — donc la possibilité d'écrire proprement.

**6. `SELECT *` sur 10 To en facturation au scan : que se passe-t-il ?**
On paie l'intégralité des colonnes et partitions lues ; quelques requêtes
peuvent coûter des milliers d'euros. Il faut projeter et filtrer.

**7. Différence entre ETL et ELT ?**
ETL transforme avant le chargement (serveur intermédiaire) ; ELT charge brut
puis transforme en SQL dans l'entrepôt, ce qui est plus simple à versionner.

**8. Pourquoi le shuffle est-il le coût principal d'un job distribué ?**
Il déplace toutes les données concernées par le réseau et le disque, pas
seulement le résultat, et impose une barrière de synchronisation.

**9. Que fait un orchestrateur que `cron` ne fait pas ?**
Dépendances, parallélisme, reprises, backfill, historique, alertes, lignage.

**10. Pourquoi une tâche doit-elle être idempotente ?**
Parce qu'elle sera relancée après un échec ; sans idempotence, un rejeu
duplique les données.

**11. Où est garanti l'ordre des messages dans Kafka ?**
Dans une partition, pas dans le topic : la clé de message détermine la
partition.

**12. À quoi sert un watermark ?**
Borner l'attente des événements en retard pour que les fenêtres se ferment et
que l'état ne grossisse pas indéfiniment.

**13. « Exactly-once » suffit-il côté moteur ?**
Non : la garantie doit être de bout en bout, donc le *sink* doit être
transactionnel ou idempotent.

**14. Pourquoi une adresse IP est-elle un sujet RGPD dans notre jeu NASA ?**
C'est une donnée personnelle : il faut la restreindre, la tronquer ou la
pseudonymiser, et documenter la rétention.

**15. Comment migrer un job MapReduce sans se tromper ?**
Le réécrire, exécuter les deux en parallèle et **comparer les chiffres**
(1 891 714 requêtes, 28 jours) avant de basculer.

## Conclusion

Les TP01 à TP04 ont construit une intuition rarement enseignée : **ce qui coûte
cher dans un système de données, c'est le déplacement et le regroupement des
données**. Le shuffle, la réplication, les petits fichiers, la facture au scan,
le watermark : ce sont six visages du même problème.

Hadoop le rendait visible, avec ses blocs, ses `part-*` et ses compteurs. Les
outils modernes le cachent sous des noms différents, et c'est précisément pour
cela qu'il faut avoir appris Hadoop d'abord : on ne peut pas optimiser ce qu'on
ne voit pas.

> **HDFS stocke, MapReduce calcule, YARN orchestre** — c'était la phrase du
> TP01. La version 2026 : **le stockage objet conserve, Spark et Flink
> calculent, Kubernetes et Airflow orchestrent, le catalogue et les tests
> garantissent.** Les verbes ont changé d'acteur, pas de nature.

---

> [← Précédent](21-architecture-production.md) · [Sommaire](../README.md)
