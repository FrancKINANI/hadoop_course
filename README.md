# Cours Big Data — Hadoop et MongoDB

Cours complet basé sur les TP01 à TP04 : journaux HTTP de la NASA, stockage
HDFS, calcul MapReduce, orchestration YARN, Hadoop Streaming et interrogation
MongoDB. Chaque chapitre est autonome mais suit l'ordre du parcours.

[![Pipeline Hadoop : NASA, HDFS, MapReduce, YARN et MongoDB](schemas/pipeline-hadoop.png)](schemas/pipeline-hadoop.svg)

## Sommaire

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

## Comment utiliser ce cours

- Lire les chapitres **dans l'ordre** pour suivre le fil rouge des TP.
- Chaque chapitre commence par un rappel et se termine par « À retenir ».
- Les commandes sont celles réellement utilisées dans l'environnement Docker
  du projet (Hadoop 3.5.0 et MongoDB 8.0).
- Les schémas sont dans [`schemas/`](schemas/) ; chaque image du cours est
  cliquable vers sa version SVG.

## Structure du dépôt

```
README.md                  ce sommaire
cours/                     le cours découpé en chapitres
  01-introduction.md
  ...
  13-questions-revision.md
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
2026–2027), des scripts du projet et des réponses du TP04.
