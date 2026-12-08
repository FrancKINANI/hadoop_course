# 16 — Stockage objet et formats colonnes

> [← Précédent](15-spark.md) · [Sommaire](../README.md) · [Suivant →](17-lakehouse.md)

Spark n'est qu'un moteur : il lit et écrit dans un stockage. En production, ce
stockage n'est presque jamais HDFS, c'est du **stockage objet** (S3, GCS, Azure
Blob, MinIO), et le format n'est presque jamais du texte, c'est du **Parquet**.

Ce chapitre montre pourquoi, et le mesure sur le jeu NASA du cours.

## Le stockage objet en cinq propriétés

| Propriété | Conséquence pratique |
|---|---|
| une URL par objet : `s3://bucket/chemin/fichier.parquet` | le « chemin » est une **clé**, pas un dossier réel |
| écriture **atomique** d'un objet complet | on ne modifie pas un fichier : on en écrit un nouveau |
| pas de `rename` ni d'`append` | d'où les fichiers temporaires `_temporary/` puis copie |
| quasi illimité, durable (99,999999999 %) | plus besoin de 3 réplicas gérés à la main |
| facturé au stockage **et** aux opérations/lecture | 1 million de petits fichiers coûte plus cher que 100 gros |

Les trois dernières lignes suffisent à expliquer l'essentiel des bonnes
pratiques du monde moderne : **gros fichiers, immuables, lus en colonnes.**

Et la leçon du TP03 se transpose telle quelle : HDFS n'aime pas les petits
fichiers parce que chaque fichier coûte une entrée au NameNode. En stockage
objet, chaque petit fichier coûte **une requête HTTP** et de la latence. Le
remède est identique : **compacter**.

## Ligne contre colonne

Un journal est du texte : une ligne = un événement. C'est parfait pour écrire,
désastreux pour analyser.

```
Format ligne (CSV, JSON, log)         Format colonne (Parquet, ORC)
┌────────────────────────────┐        ┌──────────┬────────┬──────┬────────┐
│ 01/Jul/1995,200,/a.gif     │        │ jour     │ code   │ ...  │ octets │
│ 01/Jul/1995,404,/b.gif     │   →    │ 01/Jul…  │ 200    │ ...  │ 6245   │
│ 02/Jul/1995,200,/a.gif     │        │ 01/Jul…  │ 404    │ ...  │ 0      │
└────────────────────────────┘        └──────────┴────────┴──────┴────────┘
  pour lire "code" : tout lire         pour lire "code" : un seul bloc
```

Pourquoi c'est décisif :

- **Projection** : `SELECT code` ne lit que la colonne `code`. Sur 6 colonnes,
  on évite 5/6 des octets.
- **Compression par colonne** : une colonne de codes HTTP se compresse
  admirablement (dictionnaire + RLE), une colonne de dates aussi ; une ligne
  entière se compresse mal.
- **Statistiques par bloc** (*row group*) : min/max de chaque colonne. Un
  filtre `jour = '18/Jul/1995'` saute les blocs hors intervalle — c'est le
  *predicate pushdown*, cousin du découpage en blocs du TP01.
- **Schéma embarqué** : types réels (`int32`, `int64`, `date`), pas de
  conversion au moment de la requête. Adieu les `int()` du Reducer.

| Format | Type | Usage |
|---|---|---|
| CSV / TSV | ligne, texte | échange, inspection humaine |
| JSON / JSONL | ligne, semi-structuré | API, journaux, ingestion |
| **Avro** | ligne, binaire, schéma | messages Kafka, écriture continue |
| **Parquet** | **colonne**, binaire | analytique — **le standard** |
| ORC | colonne, binaire | écosystème Hive, encore présent |

## Mesure sur le jeu NASA

Faisons exactement ce que ferait un pipeline moderne : convertir le journal
brut en Parquet, puis interroger. Les chiffres ci-dessous sont ceux obtenus en
exécutant le code sur le fichier du cours.

### 1. Convertir

```python
"""Convertit le journal NASA en Parquet (une ligne de journal = une ligne)."""
import re
import sys

import pyarrow as pa
import pyarrow.parquet as pq

DATE = re.compile(r'\[([0-9]{2}/[A-Za-z]{3}/[0-9]{4}):([01][0-9]|2[0-3]):')
RESTE = re.compile(r'"[A-Z]+ (\S+)[^"]*" (\d{3}) (\d+|-)')


def convertir(entree, sortie):
    jour, heure, ressource, code, octets = [], [], [], [], []
    with open(entree, 'r', errors='replace') as flux:
        for ligne in flux:
            m = DATE.search(ligne)
            if not m:
                continue
            jour.append(m.group(1))
            heure.append(int(m.group(2)))
            r = RESTE.search(ligne)
            ressource.append(r.group(1) if r else None)
            code.append(int(r.group(2)) if r else None)
            octets.append(int(r.group(3)) if r and r.group(3) != '-' else None)
    table = pa.table({
        'jour': pa.array(jour, pa.string()),
        'heure': pa.array(heure, pa.int8()),
        'ressource': pa.array(ressource, pa.string()),
        'code': pa.array(code, pa.int32()),
        'octets': pa.array(octets, pa.int64()),
    })
    pq.write_table(table, sortie, compression='zstd')
    return len(jour)


if __name__ == '__main__':
    print(convertir(sys.argv[1], sys.argv[2]), 'lignes')
```

```bash
python3 log_vers_parquet.py NASA_access_log_Jul95 nasa.parquet
# 1891714 lignes
```

Trois remarques de méthode :

- `errors="replace"` : le même réflexe qu'au TP02, l'ancien journal contient
  des octets non UTF-8. Sans lui, la conversion s'arrête.
- `DATE` est **le motif du TP02** : on obtient donc **1 891 714** lignes, le
  même nombre de paires que le Mapper. C'est la validation croisée.
- `RESTE` est **optionnel** (`if r else None`) : les lignes atypiques sont
  conservées avec des trous, comme un `LEFT JOIN`, pas jetées.

### 2. Le gain

| | Journal brut | Parquet zstd |
|---|---|---|
| Taille | **205 Mo** | **5,6 Mo** (÷ 36) |
| Colonnes typées | non | oui, 5 colonnes |
| Lisible par un humain | oui | non (`parquet-tools`, DuckDB) |
| Temps de conversion | — | 7 s en Python pur |

Ce n'est pas de la magie : le journal répète `199.72.81.55 - - [`, des dates et
des codes. Le dictionnaire de Parquet stocke chaque valeur unique une fois.

### 3. Interroger

DuckDB lit du Parquet directement, sans serveur, sans cluster, dans un
répertoire de travail :

```sql
SELECT jour, count(*) AS requetes
FROM read_parquet('nasa.parquet')
GROUP BY jour
ORDER BY jour;
```

Résultat **mesuré** : 28 lignes en **22 ms**, et les compteurs sont identiques
à ceux du TP02 au jour près.

```
01/Jul/1995   64714
02/Jul/1995   60265
03/Jul/1995   89584
...
28/Jul/1995   27121
```

Trois autres requêtes, pour situer le coût réel :

```sql
-- Volume total : 1 891 714 requêtes, 28 jours, 38,7 Go transférés  (~30 ms)
SELECT count(*), count(DISTINCT jour), sum(octets) / 1e9 FROM read_parquet('nasa.parquet');

-- Codes HTTP : 200 → 1 701 534 ; 304 → 132 627 ; 302 → 46 571 ;
--              404 → 10 845 ; 500 → 62 ; 403 → 54 ; 8 codes distincts  (25 ms)
SELECT code, count(*) AS n FROM read_parquet('nasa.parquet')
GROUP BY code ORDER BY n DESC;

-- Top ressources : /images/NASA-logosmall.gif → 111 388 requêtes  (~40 ms)
SELECT ressource, count(*) AS n FROM read_parquet('nasa.parquet')
GROUP BY ressource ORDER BY n DESC LIMIT 5;
```

**À comparer avec les TP.** Le même résultat par jour demandait : un cluster
Hadoop, un fichier poussé dans HDFS, un job Streaming avec deux scripts, une
sortie `part-*` à récupérer. Ici : 7 s de conversion, 22 ms de requête, sur un
portable, sans cluster.

Ce n'est pas que Hadoop était inutile : c'est que **196 Mo ne sont pas un
problème de Big Data**. La vraie question n'est jamais « quel outil », c'est
« quelle taille ». À 200 To, la réponse change — et Spark, Trino ou BigQuery
reprennent la main.

## Partitionner, encore

Le partitionnement du TP03 (`hdfs dfs -mkdir .../jour=01`) devient ici un
dossier :

```
/data/marts/par_jour/jour=1995-07-01/part-0.parquet
/data/marts/par_jour/jour=1995-07-02/part-0.parquet
```

Une requête `WHERE jour = '1995-07-02'` ne lit **que** ce dossier : c'est le
*partition pruning*. Trois règles :

| Règle | Raison |
|---|---|
| partitionner sur une colonne **filtrée souvent** | sinon aucun gain |
| viser **128 Mo à 1 Go par partition** | en dessous, on refait des petits fichiers |
| **ne pas** partitionner sur une colonne à forte cardinalité (ex. `id`) | des millions de dossiers |

Le sur-partitionnement est l'erreur classique : 5 ans × 365 jours × 24 heures
= 43 800 dossiers, dont la plupart contiennent quelques kilo-octets. Le
*bucket* met alors plus de temps à lister les fichiers qu'à lire les données.

## Le schéma en couches (médaillon)

Une organisation devenue standard, indépendante de l'outil :

| Couche | Contenu | Format | Analogie avec le cours |
|---|---|---|---|
| **bronze** (raw) | la donnée brute, telle quelle | texte/JSON | `hdfs dfs -put NASA…` |
| **silver** (clean) | typée, dédoublonnée, filtrée | Parquet | sortie `part-*` du job |
| **gold** (marts) | agrégats prêts pour le métier | Parquet, tables | `trafic_tp02` dans MongoDB |

Chaque couche est **rejouable** depuis la précédente. Si une règle métier
change, on reconstruit silver et gold ; bronze reste la vérité d'origine. C'est
la version industrielle du `--mode upsert` du TP04 : on ne corrige pas un
résultat à la main, on rejoue la transformation.

## À retenir

1. Stockage objet = **clé → objet atomique**, pas de dossier ni de `rename` ;
   il faut donc **gros fichiers** et **immuabilité**.
2. Les petits fichiers coûtent cher pour la même raison qu'en HDFS : une
   entrée de métadonnées / une requête par fichier.
3. **Parquet** (colonne) divise ici le volume par **36** et rend la requête
   quasi instantanée : projection, compression, statistiques.
4. Une seule conversion en Parquet sert **tous** les moteurs : DuckDB, Spark,
   Trino, BigQuery lisent le même fichier.
5. **Partitionner** accélère, **sur-partitionner** ralentit.
6. La question n'est pas « Hadoop ou Spark », c'est **la taille des données** :
   200 Mo sur un portable, 200 To sur un cluster.
7. Les couches **bronze → silver → gold** rendent le pipeline rejouable.

---

> [← Précédent](15-spark.md) · [Sommaire](../README.md) · [Suivant →](17-lakehouse.md)
