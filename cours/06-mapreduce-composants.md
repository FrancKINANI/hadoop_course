# 06 — MapReduce : composants internes

> [← Précédent](05-mapreduce.md) · [Sommaire](../README.md) · [Suivant →](07-yarn.md)

Le chapitre 05 présente le modèle Map → Shuffle → Reduce et le WordCount. Ce
chapitre détaille le **trajet complet d'un job** : découpe de l'entrée,
`InputFormat`, Mapper, Combiner, Partitioner, shuffle, Reducer, `OutputFormat`,
tolérance aux pannes et paramètres de réglage.

---

## 1. Le trajet d'un job

Quand on lance :

```bash
hadoop jar mon-job.jar wordcount /entree /sortie
```

il se passe schématiquement :

```
Client
  │ 1. calcule les splits (InputFormat)
  │ 2. copie le JAR, la configuration et les splits dans HDFS (.staging)
  ▼
ResourceManager
  │ 3. alloue un conteneur pour l'ApplicationMaster
  ▼
ApplicationMaster
  │ 4. demande des conteneurs pour les Maps et les Reduces
  │ 5. surveille les tâches, relance les échecs
  ▼
NodeManagers → conteneurs → tâches Map / Reduce
  │ 6. chaque tâche écrit son résultat dans HDFS
  ▼
Sortie : _SUCCESS + part-r-00000
```

Le client ne fait pas le calcul : il prépare le job, le soumet, puis attend.
L'**ApplicationMaster** est le chef d'orchestre d'une application ; YARN lui
fournit les conteneurs (voir chapitre 07).

---

## 2. InputFormat, splits et RecordReader

### 2.1 Le split

Un **split** est une tranche logique de l'entrée confiée à un Mapper. Pour un
fichier HDFS, la taille d'un split vaut par défaut la taille d'un bloc
(128 Mio), mais ce n'est pas une obligation :

- `mapreduce.input.fileinputformat.split.minsize` ;
- `mapreduce.input.fileinputformat.split.maxsize` ;
- un fichier plus petit qu'un bloc donne un seul split.

Un split ne contient pas les données : il contient une **référence** (fichier,
offset, longueur). Le Mapper lit ensuite les octets via le `RecordReader`.

> **Bloc ≠ split.** Le bloc est l'unité de stockage HDFS ; le split est l'unité
> de lecture MapReduce. Ils coïncident souvent, ce qui permet au Mapper de lire
> **localement** le bloc, mais un split peut couvrir plusieurs blocs ou une
> partie de bloc.

### 2.2 InputFormat

`InputFormat` répond à deux questions :

1. `getSplits()` : comment découper l'entrée ?
2. `createRecordReader()` : comment transformer les octets en paires
   clé/valeur ?

| InputFormat | Clé | Valeur |
|---|---|---|
| `TextInputFormat` | offset de la ligne (`LongWritable`) | contenu de la ligne (`Text`) |
| `KeyValueTextInputFormat` | texte avant le séparateur | texte après le séparateur |
| `NLineInputFormat` | offset | N lignes par split |
| `SequenceFileInputFormat` | clé du fichier | valeur du fichier |
| `CombineFileInputFormat` | selon l'implémentation | regroupe plusieurs petits fichiers |

`TextInputFormat` est le format par défaut : c'est lui qui explique pourquoi
le Mapper de WordCount reçoit `(offset, ligne)` et ignore l'offset.

### 2.3 RecordReader

Le `RecordReader` lit le split et appelle le Mapper pour chaque enregistrement.
Il gère les frontières de split : une ligne à cheval sur deux splits est lue
par un seul Mapper, ce qui évite de la couper.

---

## 3. Le Mapper

Un Mapper a trois méthodes :

```java
setup(Context context)        // une fois, avant les enregistrements
map(K1 key, V1 value, Context context)  // pour chaque enregistrement
cleanup(Context context)      // une fois, à la fin
```

`context.write(k2, v2)` émet une paire intermédiaire. Le Mapper peut :

- émettre **plusieurs** paires pour un enregistrement ;
- n'émettre **aucune** paire (filtrage) ;
- conserver un état dans des champs d'instance entre les appels.

Le nombre de Mappers est égal au nombre de splits, pas au nombre de fichiers.
Un fichier de 300 Mio avec des blocs de 128 Mio donne généralement **3
splits**, donc 3 Mappers.

---

## 4. Le Combiner

Le Combiner est un **mini-Reducer exécuté côté Map**, avant l'envoi des données
au Reducer. Il agrège localement les paires de même clé :

```
Map 1 : (a, 1), (a, 1), (b, 1)  →  Combiner  →  (a, 2), (b, 1)
```

Avantages :

- moins de paires envoyées dans le shuffle ;
- moins de réseau et moins de disque ;
- un Reducer qui reçoit déjà des sommes partielles.

Contraintes :

- les types d'entrée et de sortie du Combiner doivent être ceux du **Mapper**
  (et ceux attendus par le Reducer) ;
- l'opération doit être **associative et commutative** : somme, max, min,
  comptage. Une moyenne ne se combine pas directement (il faut une somme et
  un compteur) ;
- Hadoop ne garantit pas que le Combiner s'exécute : le résultat doit rester
  correct sans lui.

En WordCount, on utilise souvent la même classe que le Reducer :

```java
job.setCombinerClass(IntSumReducer.class);
```

---

## 5. Le Partitioner

Le Partitioner décide **quel Reducer reçoit chaque clé**. Le partitionner par
défaut est `HashPartitioner` :

```java
partition = (key.hashCode() & Integer.MAX_VALUE) % numReduceTasks;
```

Conséquences :

- une même clé va toujours au même Reducer ;
- avec un seul Reducer, tout arrive au même endroit ;
- un partitionneur mal choisi peut créer des **partitions déséquilibrées**
  (un Reducer surchargé, les autres inactifs).

Un Partitioner personnalisé est utile pour :

- envoyer une plage de clés à un Reducer précis ;
- équilibrer selon la fréquence des clés ;
- faire du **secondary sort** (trier les valeurs d'une clé).

En Streaming, on peut fournir un exécutable avec `-partitioner`.

---

## 6. Le Shuffle et le Sort en détail

Le shuffle est la phase la plus coûteuse. Il relie les Mappers aux Reducers.

### 6.1 Côté Map : buffer, spill, merge

Chaque Mapper écrit ses paires dans un **buffer circulaire en mémoire**
(`mapreduce.task.io.sort.mb`, 100 Mio par défaut). Quand le buffer atteint un
seuil (`mapreduce.map.sort.spill.percent`, 0,80 par défaut) :

1. les paires sont **partitionnées** par clé ;
2. chaque partition est **triée** par clé ;
3. le Combiner est appliqué si présent ;
4. le résultat est écrit dans un **fichier spill** sur disque.

À la fin du Mapper, les fichiers spill sont **fusionnés** en un seul fichier
trié et partitionné.

### 6.2 Le fetch

Les Reducers récupèrent leurs partitions auprès des Mappers (HTTP). Le nombre
de transferts parallèles est contrôlé par
`mapreduce.reduce.shuffle.parallelcopies` (5 par défaut). C'est ici que le
réseau devient le facteur limitant.

### 6.3 Côté Reduce : merge et tri

Le Reducer fusionne les segments récupérés, trie par clé, puis regroupe les
valeurs d'une même clé. Il appelle ensuite `reduce()` une fois par clé, avec
un itérateur sur les valeurs.

Le tri est **total par clé** : toutes les valeurs d'une clé sont contiguës.
C'est ce contrat qui permet au Reducer de calculer une somme sans garder tout
en mémoire.

### 6.4 Compression

Compresser les sorties intermédiaires réduit le trafic réseau, au prix d'un
peu de CPU. On utilise souvent Snappy ou LZ4 pour le shuffle, et gzip/bzip2
pour les sorties finales.

---

## 7. Le Reducer

```java
reduce(K2 key, Iterable<V2> values, Context context)
```

Le Reducer reçoit une clé et **toutes** ses valeurs. Il peut :

- sommer, compter, moyenner, construire une liste ;
- filtrer les clés selon un seuil ;
- écrire plusieurs résultats pour une clé.

Point important : l'itérateur de valeurs **réutilise l'objet** entre les
appels. Si on veut conserver les valeurs, il faut les copier (par exemple dans
une `ArrayList`), pas garder la référence.

Le nombre de Reducers est fixé par `mapreduce.job.reduces` (1 par défaut). Le
nombre de fichiers `part-r-*` correspond au nombre de Reducers.

---

## 8. OutputFormat et commit

`OutputFormat` décide comment écrire le résultat :

| OutputFormat | Résultat |
|---|---|
| `TextOutputFormat` | `clé<TAB>valeur` en texte |
| `SequenceFileOutputFormat` | fichier binaire clé/valeur |
| `NullOutputFormat` | aucune sortie (job utilitaires) |

Le `FileOutputCommitter` gère le caractère **atomique** de la sortie : les
fichiers sont d'abord écrits dans un répertoire temporaire, puis renommés. Si
le job échoue, la sortie n'est pas publiée. En cas de succès, Hadoop écrit un
fichier vide `_SUCCESS`.

---

## 9. L'exécution spéculative

Un **straggler** est une tâche anormalement lente (disque fatigué, nœud
surchargé). Hadoop peut lancer une **copie spéculative** de la tâche sur un
autre nœud. La première tentative qui termine gagne ; l'autre est tuée.

- `mapreduce.map.speculative` ;
- `mapreduce.reduce.speculative`.

À désactiver pour les tâches non idempotentes (écriture dans une base
externe, envoi d'e-mail), sinon la copie peut produire un doublon.

---

## 10. Tolérance aux pannes

| Panne | Réaction |
|---|---|
| Tâche Map/Reduce échoue | nouvelle tentative, jusqu'à `mapreduce.map.maxattempts` / `reduce.maxattempts` (4) |
| Nœud tombe | les tâches en cours sont relancées ailleurs |
| ApplicationMaster tombe | YARN relance une tentative d'AM (`yarn.resourcemanager.am.max-attempts`, 2) |
| Nœud régulièrement fautif | blacklisting |
| Trop d'échecs | le job passe en `FAILED` |

Les sorties des tâches qui ont réussi sont conservées : on ne relance que ce
qui a échoué.

---

## 11. Compteurs et suivi

Hadoop expose des **compteurs** :

- `Map input records` : enregistrements lus ;
- `Map output records` : paires émises ;
- `Reduce input groups` : clés distinctes ;
- `Reduce output records` : lignes écrites ;
- `HDFS bytes read/written` ;
- compteurs personnalisés (`enum`) pour le métier.

Le suivi se fait via :

```bash
yarn application -list
yarn logs -applicationId application_...
mapred job -history <job-history-file>
```

et l'interface du ResourceManager (`http://localhost:8088`).

---

## 12. Localité des données

Hadoop essaie de placer chaque Mapper **sur le nœud qui contient le bloc** :

| Niveau | Signification |
|---|---|
| `NODE_LOCAL` | le split est sur le même nœud |
| `RACK_LOCAL` | le split est sur un nœud du même rack |
| `ANY` | aucun emplacement proche disponible |

Si la localité n'est pas possible immédiatement, le scheduler peut attendre
quelques instants (delay scheduling) avant d'accepter un nœud distant. C'est
le principe « déplacer le calcul vers les données », souvent moins coûteux que
déplacer les données.

---

## 13. Paramètres utiles

| Paramètre | Rôle | Valeur indicative |
|---|---|---|
| `mapreduce.job.reduces` | nombre de Reducers | 1 |
| `mapreduce.task.io.sort.mb` | buffer de tri côté Map | 100 Mio |
| `mapreduce.map.sort.spill.percent` | seuil de spill | 0.80 |
| `mapreduce.reduce.shuffle.parallelcopies` | transferts parallèles | 5 |
| `mapreduce.map.memory.mb` | mémoire d'un conteneur Map | selon le cluster |
| `mapreduce.reduce.memory.mb` | mémoire d'un conteneur Reduce | selon le cluster |
| `mapreduce.map.maxattempts` | tentatives Map | 4 |
| `mapreduce.reduce.maxattempts` | tentatives Reduce | 4 |
| `mapreduce.map.speculative` | copies spéculatives | true |
| `mapreduce.output.fileoutputformat.compress` | compression de sortie | false |

---

## 14. Lien avec Hadoop Streaming

En Streaming, le Mapper et le Reducer sont des **processus externes**. Hadoop
leur donne stdin/stdout et applique le même shuffle :

```
ligne lue → mapper (stdin) → "clé<TAB>valeur" (stdout)
          → shuffle/sort → reducer (stdin) → résultat (stdout)
```

On peut aussi fournir un Combiner et un Partitioner externes :

```bash
hadoop jar hadoop-streaming.jar \
  -files mapper.py,reducer.py,combiner.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer.py" \
  -combiner "python3 combiner.py" \
  -input /entree -output /sortie
```

Les types sont du texte : la clé et la valeur sont séparées par une tabulation,
et le Reducer doit convertir les valeurs (`int`) avant de les additionner.

---

## À retenir

- Un job MapReduce est **découpé en splits**, pas en fichiers.
- `InputFormat` décide de la découpe et du `RecordReader`.
- Le **Mapper** émet des paires ; le **Combiner** agrège localement ; le
  **Partitioner** choisit le Reducer.
- Le **shuffle** trie, partitionne, transfère et fusionne ; c'est le coût
  principal.
- Le **Reducer** reçoit les valeurs contiguës d'une clé et produit le résultat.
- La **tolérance aux pannes** repose sur les tentatives, le blacklisting et la
  relance de l'ApplicationMaster.
- La **localité** consiste à envoyer le calcul près des blocs.

---

> [← Précédent](05-mapreduce.md) · [Sommaire](../README.md) · [Suivant →](07-yarn.md)
