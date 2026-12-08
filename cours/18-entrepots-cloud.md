# 18 — Entrepôts cloud et moteurs de requête

> [← Précédent](17-lakehouse.md) · [Sommaire](../README.md) · [Suivant →](19-orchestration.md)

Un format de table ne calcule rien. Pour répondre à une question, il faut un
**moteur** : c'est la couche 3 de la pile du chapitre 14. Ce chapitre compare
les familles de moteurs, explique comment ils facturent, et donne la règle de
choix.

## Deux familles, une même idée

| Famille | Exemples | Stockage | Modèle |
|---|---|---|---|
| **Entrepôt cloud** (*warehouse*) | BigQuery, Snowflake, Redshift, Synapse, Fabric | interne, propriétaire, souvent colonne | on charge les données **dans** l'entrepôt |
| **Moteur lakehouse** (*query engine*) | Trino/Athena, Databricks SQL, Spark SQL, DuckDB, ClickHouse | externe (S3, Iceberg) | on interroge les fichiers **là où ils sont** |
| **Base analytique embarquée** | DuckDB, SQLite, Polars | fichier local | un processus, zéro serveur |

Les deux familles partagent la même architecture interne :

```
   SQL  ──►  planificateur (optimiseur)  ──►  exécution parallèle MPP
                     │                            │
             pousse les filtres            N nœuds/workers lisent
             et les colonnes               des tranches en parallèle
                     │                            │
                     └──────► cache de résultats ◄┘
```

Ce sont exactement les mécanismes du TP01 : découper, paralléliser, pousser le
travail vers les données, regrouper (shuffle). La différence est qu'on ne
possède plus les machines.

## Ce qui distingue les produits

| Critère | BigQuery | Snowflake | Databricks SQL | Trino / Athena | DuckDB |
|---|---|---|---|---|---|
| Modèle | serverless, slots | entrepôt à taille fixe | entrepôt + Photon | serverless/self-hosted | embarqué |
| Facturation | **octets scannés** | **temps de calcul** (crédits) | temps de calcul (DBU) | octets scannés | gratuit, local |
| Stockage | interne ou BigLake | interne ou Iceberg | S3/ADLS + Delta | S3 (Iceberg/Hive/Delta) | fichier |
| Force | simplicité, zéro admin | séparation calcul/stockage, gouvernance | lakehouse + ML | fédération multi-sources | rapidité sur un laptop |
| Limite | coût si mal filtré | coût si entrepôt mal dimensionné | dépend de l'écosystème | dépend de l'admin | une seule machine |

Les tarifs bougent chaque année : retenez le **modèle** de facturation, pas le
prix exact.

## Le coût, seule vraie compétence à acquérir

Deux modes de facturation, deux réflexes opposés.

**Facturation au scan (BigQuery, Athena, Trino managé).** Payer de l'ordre de
6 $ par téraoctet analysé change tout (la grille tarifaire bouge : vérifier
celle du jour) :

```sql
-- MAUVAIS : lit toutes les colonnes de toutes les partitions
SELECT * FROM trafic WHERE annee = 2026;

-- BON : ne lit qu'une colonne et qu'un mois
SELECT count(*) FROM trafic
WHERE annee = 2026 AND mois = 12 AND code >= 500;
```

Ordre de grandeur : une table de 10 To interrogée sans filtre coûte ~60 $ **par
requête**. Cent fois par jour : ~6 000 $ par jour. Avec une partition par mois
et une sélection de colonnes, la même réponse tombe à quelques centimes.

**Facturation au temps de calcul (Snowflake, Databricks, Redshift).** Le coût
vient du temps où l'entrepôt tourne :

| Réflexe | Effet |
|---|---|
| `AUTO_SUSPEND` court (60 s) | on ne paie pas l'inactivité |
| entrepôt dimensionné juste | un XL coûte 4× un M ; souvent inutile |
| mise en cache des résultats | requêtes répétées quasi gratuites |
| tables matérialisées pour les tableaux de bord | calcul fait une fois |
| éviter les jointures explosives | un *cross join* accidentel peut coûter des heures |

Dans les deux modèles, la même règle : **réduire les octets lus et le temps de
calcul**. C'est la version budgétaire de « filtrer tôt, projeter tôt ».

## ELT : l'ordre des opérations a changé

| | ETL classique (Hadoop) | ELT moderne |
|---|---|---|
| Ordre | extraire → transformer → charger | extraire → charger → transformer |
| Où | serveur intermédiaire (Spark) | **dans** l'entrepôt (SQL) |
| Qui écrit les règles | un développeur Java | un analyste / analytics engineer |
| Outil | MapReduce, Spark | **dbt**, SQL |

Pourquoi ce renversement ? Parce que le stockage est bon marché et le calcul
élastique : on charge brut (bronze), puis on transforme en SQL versionné
(chapitre 19). Le résultat est plus simple à auditer et à faire évoluer.

## La même question, partout

Notre analyse des journaux NASA, écrite de quatre façons.

**DuckDB (local, le plus rapide à mettre en place) :**

```sql
SELECT jour, count(*) AS requetes
FROM read_parquet('nasa.parquet')
GROUP BY jour ORDER BY jour;
-- 28 lignes, 22 ms (mesuré au chapitre 16)
```

**BigQuery (serverless, sur une table externe Parquet ou une table native) :**

```sql
SELECT jour, COUNT(*) AS requetes
FROM `projet.datalake.trafic`
WHERE jour BETWEEN DATE '1995-07-01' AND DATE '1995-07-31'
GROUP BY jour
ORDER BY jour;
```

**Snowflake (sur Iceberg externe) :**

```sql
SELECT jour, COUNT(*) AS requetes
FROM trafic
WHERE jour >= '1995-07-01' AND jour < '1995-08-01'
GROUP BY jour
ORDER BY jour;
```

**Trino (fédération, si les fichiers sont dans S3 avec une table Hive/Iceberg) :**

```sql
SELECT jour, count(*) AS requetes
FROM iceberg.silver.trafic
GROUP BY jour
ORDER BY jour;
```

Le SQL est presque identique. Ce qui change : le coût, la latence, la
gouvernance et la maintenance. **La portabilité du SQL est la vraie raison
d'apprendre le SQL** plutôt que l'API d'un produit.

## Choisir : l'arbre de décision

1. **Moins de ~50 Go, une seule machine suffit ?** → DuckDB, Polars, Postgres.
   Pas de plateforme, pas de facture.
2. **Données déjà dans un lac (S3) et plusieurs formats/sources ?** → Trino ou
   Athena (fédération), ou Databricks/Spark SQL.
3. **Équipe plutôt SQL, besoin de tableaux de bord, peu d'admin ?** →
   BigQuery ou Snowflake.
4. **Machine learning et lakehouse dans le même outil ?** → Databricks.
5. **Écosystème Microsoft / Power BI ?** → Fabric ou Synapse.
6. **Événements à la seconde, latence < 1 s ?** → chapitre 20 (Flink,
   ClickHouse), pas un entrepôt.

Et la question qui tranche souvent : **qui va administrer ?** Un Trino
auto-hébergé est excellent et coûteux en temps d'ingénieur. Un BigQuery est
moins flexible et ne demande personne.

## À retenir

1. Un **entrepôt cloud** charge les données chez lui ; un **moteur lakehouse**
   interroge les fichiers sur le stockage objet.
2. Tous partagent la même mécanique : colonnes, MPP, *pushdown*, shuffle, cache.
3. La facturation se fait **au scan** ou **au temps de calcul** : dans les deux
   cas, réduire les octets lus est le premier levier.
4. `SELECT *` sans filtre est la première cause de facture surprise.
5. **ELT** (charger puis transformer en SQL) a remplacé ETL pour l'analytique.
6. Sous ~50 Go, **un laptop suffit** : DuckDB répond en millisecondes là où un
   cluster coûte cher.
7. Le SQL est portable, les API des produits ne le sont pas.

---

> [← Précédent](17-lakehouse.md) · [Sommaire](../README.md) · [Suivant →](19-orchestration.md)
