# 17 — Lakehouse : Iceberg, Delta Lake et Hudi

> [← Précédent](16-stockage-et-parquet.md) · [Sommaire](../README.md) · [Suivant →](18-entrepots-cloud.md)

Un dossier de Parquet sur S3 n'est **pas** une table. C'est un tas de fichiers.
Le chapitre 16 a montré le gain de performance ; il a laissé de côté le
problème suivant, qui est le vrai sujet de production : **comment modifier,
corriger et versionner ces fichiers sans tout casser ?**

## Ce qu'un lac de fichiers ne sait pas faire

| Besoin | Fichiers Parquet seuls | Conséquence |
|---|---|---|
| insérer 3 lignes | réécrire le fichier concerné | un lecteur peut voir un état intermédiaire |
| supprimer une ligne (RGPD) | trouver les fichiers qui la contiennent | coûteux et non atomique |
| deux jobs écrivent en même temps | conflit de fichiers | données dupliquées ou perdues |
| revenir à l'état d'hier | pas d'historique | sauvegarde complète |
| faire évoluer le schéma | réécriture totale | rupture pour les lecteurs |
| lister la table | `LIST` sur des milliers de fichiers | lent et facturé |

Un entrepôt classique (Snowflake, BigQuery, Postgres) offre ces garanties
depuis toujours. Un lac de fichiers non. Le **lakehouse** consiste à ajouter
ces garanties **par-dessus les fichiers Parquet**, sans renoncer au stockage
objet.

## L'idée : un journal de métadonnées

Un **format de table** (*table format*) est une couche de métadonnées qui dit
quels fichiers composent la table **à un instant donné**.

```
   Requête SQL
       │
       ▼
  ┌─────────────────────────┐
  │ CATALOGUE               │  nom de table → emplacement + schéma
  └───────────┬─────────────┘
              ▼
  ┌─────────────────────────┐
  │ SNAPSHOT (version N)    │  liste immuable de fichiers de données
  │  ├─ manifest 1          │
  │  └─ manifest 2          │
  └───────────┬─────────────┘
              ▼
  ┌─────────────────────────┐
  │ Parquet : data files    │  les octets, sur S3
  └─────────────────────────┘
```

- Écrire = produire de **nouveaux** fichiers + un **nouveau snapshot**.
  L'ancien snapshot reste lisible : les lecteurs en cours ne sont pas perturbés.
- Un commit est **atomique** : soit le snapshot est publié, soit non. C'est
  l'équivalent du `rename` atomique d'HDFS, appliqué aux métadonnées.
- Les fichiers ne sont jamais modifiés en place : d'où le **time travel** et
  les lectures cohérentes sans verrou.

C'est une transposition directe de deux mécanismes déjà vus :

| HDFS (chapitre 04) | Format de table |
|---|---|
| `fsimage` = photo du namespace | **snapshot** = photo de la table |
| `edits` = journal des modifications | **manifest / journal de commits** |
| block report = quels blocs sur quel nœud | **manifest** = quels fichiers, avec leurs statistiques |
| NameNode = service de noms | **catalogue** (REST, Glue, Unity, HMS) |
| checkpoint du SecondaryNameNode | **compaction des métadonnées** |

## Les trois formats

| | **Apache Iceberg** | **Delta Lake** | **Apache Hudi** |
|---|---|---|---|
| Origine | Netflix → Apache | Databricks → Linux Foundation | Uber → Apache |
| Métadonnées | arborescence de manifests + snapshots | journal `_delta_log/` en JSON | timeline + index de fichiers |
| Standard ouvert | oui, **spec + REST catalog** | oui (Delta Standalone, UniForm) | oui |
| Points forts | indépendance moteur, partitionnement caché, évolution de partition | intégration Databricks, `MERGE` mature, *liquid clustering* | upserts massifs, *copy-on-write* / *merge-on-read* |
| Moteurs | Spark, Trino, Flink, BigQuery, Snowflake, DuckDB (extension) | Spark, Databricks, Trino, Flink | Spark, Flink, Trino |
| Maturité 2026 | très large adoption | très large adoption | solide, plus spécialisé |

Trois formats pour la même idée. En pratique, on choisit **selon la
plateforme** : Databricks → Delta ; ailleurs → Iceberg. Les trois savent
maintenant coexister, et certains entrepôts lisent Iceberg nativement, ce qui
réduit le risque de choix.

## Les garanties obtenues

| Garantie | Ce que ça change |
|---|---|
| **ACID** | deux jobs concurrents ne se marchent plus dessus |
| **Time travel** | `SELECT ... FOR VERSION AS OF 12` : relire l'état d'hier |
| **MERGE / upsert** | corriger une ligne sans réécrire la table |
| **Évolution de schéma** | ajouter une colonne sans casser les lecteurs |
| **Partitionnement caché** | changer la stratégie sans réécrire les requêtes |
| **Statistiques par fichier** | un planificateur saute les fichiers inutiles |

## En SQL

```sql
-- Créer une table dans un lac (le catalogue enregistre l'emplacement)
CREATE TABLE trafic (
    jour      DATE,
    heure     INT,
    ressource STRING,
    code      INT,
    octets    BIGINT
) USING iceberg
PARTITIONED BY (months(jour))
LOCATION 's3://data-lake/silver/trafic';

-- Charger une couche (bronze → silver), en remplaçant la partition concernée
INSERT INTO trafic
SELECT to_date(jour, 'dd/MMM/yyyy'), heure, ressource, code, octets
FROM bronze.nasa_logs
WHERE jour IS NOT NULL;

-- Corriger / compléter : idempotent, comme le --mode upsert du TP04
MERGE INTO trafic AS cible
USING corrections AS source
   ON cible.jour = source.jour AND cible.ressource = source.ressource
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;

-- Relire l'état d'il y a une heure
SELECT count(*) FROM trafic VERSION AS OF '2026-12-08 18:00:00';

-- Supprimer une ligne (droit à l'effacement)
DELETE FROM trafic WHERE ressource = '/secret/rapport.pdf';

-- Ranger : regrouper les petits fichiers et trier
-- (syntaxe Delta ; en Iceberg : rewrite_data_files avec z_order)
OPTIMIZE trafic ZORDER BY (jour, code);
```

`OPTIMIZE` (Delta) ou `rewrite_data_files` (Iceberg) est **la** maintenance à
planifier : sans elle, un job qui ajoute 1 000 lignes par minute produit
1 440 petits fichiers par jour, et les requêtes ralentissent. C'est le
problème des petits fichiers du TP03, en version industrielle.

`VACUUM` (Delta) / `expire_snapshots` (Iceberg) supprime les fichiers devenus
inutiles : sans ça, le time travel conserve tout pour toujours.

## Ce que le lakehouse remplace

| Brique historique | Rôle | Aujourd'hui |
|---|---|---|
| Hive metastore + tables externes | catalogue + table | catalogue REST / Glue / Unity |
| HDFS + `fsck` | intégrité, placement | format de table + snapshots |
| `INSERT OVERWRITE PARTITION` | mise à jour idempotente | `MERGE INTO`, `overwritePartitions` |
| sqoop + batch nocturne | synchronisation | `MERGE` continu, CDC |
| réplication 3× | durabilité | stockage objet |
| compaction manuelle | petits fichiers | `OPTIMIZE` planifié |

## Les limites à connaître

- **Le lakehouse n'est pas une base transactionnelle.** Pas de commit en
  microsecondes ni de contrainte forte : pour des milliers d'écritures à la
  seconde en OLTP, c'est Postgres/Cassandra, pas Iceberg.
- **Le coût du listing et des petits fichiers reste** : une mauvaise
  ingestion casse un lakehouse comme elle cassait HDFS.
- **La concurrence a ses limites** : beaucoup d'écritures simultanées dans la
  même partition provoquent des conflits de commit et des reprises.
- **Ce n'est pas magique sur les requêtes ponctuelles** : sans moteur
  performant (Spark, Trino, BigQuery), les fichiers restent des fichiers.

## À retenir

1. Un lac de Parquet n'est **pas** une table : il manque ACID, schéma, version,
   atomicité.
2. Un **format de table** ajoute une couche de métadonnées (snapshots,
   manifests) au-dessus de fichiers immuables.
3. **Iceberg**, **Delta Lake**, **Hudi** font la même chose avec des
   implémentations différentes ; le choix suit la plateforme.
4. **Time travel**, **MERGE**, évolution de schéma, partitionnement caché sont
   les quatre fonctions qui justifient le lakehouse.
5. `OPTIMIZE`/`rewrite_data_files` et `VACUUM`/`expire_snapshots` sont des
   **tâches de production**, pas des options.
6. Les concepts d'HDFS se retrouvent à l'identique : `fsimage` → snapshot,
   block report → manifest, NameNode → catalogue.

---

> [← Précédent](16-stockage-et-parquet.md) · [Sommaire](../README.md) · [Suivant →](18-entrepots-cloud.md)
