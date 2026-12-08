# 05 — MapReduce : le calcul distribué

> [← Précédent](04-hdfs-composants.md) · [Sommaire](../README.md) · [Suivant →](06-mapreduce-composants.md)

## Le modèle en deux temps

MapReduce exprime un calcul comme une suite d'opérations sur des paires
**clé → valeur** :

```
Données brutes
     │
     ▼
  MAP (une fonction par enregistrement)  ──►  (k1, v1), (k2, v2), ...
     │
     ▼
  SHUFFLE & SORT (regrouper les mêmes clés, trier)
     │
     ▼
  REDUCE (agréger les valeurs d'une même clé)  ──►  résultat
```

Le programmeur écrit seulement **Map** et **Reduce** ; Hadoop gère le
découpage, la distribution, le tri, les pannes et la reprise.

## WordCount, pas à pas

WordCount compte les occurrences de chaque mot (ici, chaque « token » séparé
par des espaces).

Ligne d'exemple :

```
199.72.81.55 - - [01/Jul/1995:00:00:01 -0400] "GET /history/apollo/ HTTP/1.0" 200 6245
```

**Map** découpe et émet, pour chaque token, la paire `(token, 1)` :

```
(199.72.81.55, 1)
(-, 1)
("GET, 1)
(/history/apollo/, 1)
(HTTP/1.0", 1)
(200, 1)
(6245, 1)
```

**Shuffle & Sort** regroupe toutes les valeurs d'une même clé :

```
"GET          → [1, 1, 1, 1, ...]
200           → [1, 1, 1, ...]
/history/...  → [1, 1, ...]
```

**Reduce** additionne :

```
"GET          12 345
200           98 765
/history/...  42
```

Équivalent en pseudo-code :

```python
# Map
for token in ligne.split():
    emit(token, 1)

# Reduce
for cle, valeurs in groupes:
    emit(cle, sum(valeurs))
```

[![Phases MapReduce : trois Mappers traitent trois splits en parallèle, le shuffle partitionne et trie les paires, un Reducer additionne les valeurs](../schemas/mapreduce-phases.png)](../schemas/mapreduce-phases.svg)

*Figure 4 — Détail des phases. Les trois Mappers travaillent en parallèle sur des splits différents ; le shuffle rapproche les paires de même clé et les trie ; le Reducer reçoit les valeurs contiguës et produit un total par clé. Le nombre de Mappers dépend du nombre de splits : trois sont représentés pour illustrer le parallélisme, et le token `200` avec la valeur 98 765 sont illustratifs.*

Le TP01 utilise le WordCount **fourni** dans
`hadoop-mapreduce-examples-*.jar` ; le TP02 réécrit ce mécanisme en Python.

## Shuffle et Sort : le cœur caché

Le **shuffle** est l'étape la plus coûteuse : les sorties des Mappers sont
triées localement, partitionnées par clé, puis transférées aux Reducers. Chaque
Reducer reçoit **toutes les valeurs d'une même clé**, contiguës et triées.
C'est ce contrat qui permet au Reducer de sommer sans garder toute la mémoire :
il traite les clés une par une.

Avec plusieurs Reducers, un **partitioner** (par défaut `hash(key) % nb`) décide
quel Reducer reçoit quelle clé. Avec un seul Reducer, tout arrive au même
endroit, ce qui est le cas des TP.

## Lancer un job et lire les compteurs

```bash
time hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar \
  wordcount /user/$USER/tp_nasa/input /user/$USER/tp_nasa/output_wordcount
```

- `hadoop jar` lance une application Java contenant le job.
- `wordcount` est le nom du programme dans le JAR.
- L'entrée est un **dossier** HDFS (tous ses fichiers sont lus).
- La sortie est un **dossier qui ne doit pas exister**.

Hadoop refuse d'écraser une sortie pour éviter de perdre un résultat. D'où :

```bash
hdfs dfs -rm -r -f /user/$USER/tp_nasa/output_wordcount
```

Compteurs utiles :

| Compteur | Signification |
|---|---|
| `Map input records` | lignes lues par les Mappers |
| `Map output records` | paires émises par les Mappers |
| `Reduce input groups` | clés distinctes reçues par les Reducers |
| `Reduce output records` | lignes écrites dans le résultat |
| `HDFS bytes read/written` | volumes lus/écrits dans HDFS |

`Map output records` peut être **inférieur** à `Map input records` : une ligne
vide, mal formée ou filtrée ne produit aucune paire. C'est exactement ce que
montre le TP02 : **1 891 715** lignes lues, **1 891 714** paires émises.

Les mesures de `time` :

- `real` : durée murale (ce que l'utilisateur attend) ;
- `user` : temps CPU en mode utilisateur ;
- `sys` : temps CPU du noyau.

## Les fichiers de sortie

| Fichier | Rôle |
|---|---|
| `_SUCCESS` | fichier vide : le job s'est terminé correctement |
| `part-r-00000` | résultat du premier Reducer (`r` = reduce) |
| `part-m-00000` | résultat d'un Map-only job (`m` = map), sans Reduce |

Le nombre de fichiers `part-r-*` correspond au nombre de Reducers.

## Les limites de WordCount

WordCount découpe **uniquement sur les espaces**. Il ne comprend pas la
structure d'un journal HTTP :

- `"GET` (avec guillemet) et `GET` sont deux clés différentes ;
- `HTTP/1.0"` garde le guillemet fermant ;
- le nombre associé à `200` peut provenir d'un autre champ que le code HTTP ;
- les URL, dates et tailles sont mélangées.

Conclusion : WordCount est une **première exploration** (quels tokens
dominent ?), pas une analyse métier fiable. Pour compter les vrais codes HTTP,
il faut **parser les colonnes** : c'est le TP02.

---

> [← Précédent](04-hdfs-composants.md) · [Sommaire](../README.md) · [Suivant →](06-mapreduce-composants.md)
