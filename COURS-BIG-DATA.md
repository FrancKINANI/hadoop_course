# Cours complet — Big Data avec Hadoop et MongoDB

## Parcours des TP01 à TP04 — ISMAGI

Ce document explique **toutes les notions** vues dans les quatre TP, dans l'ordre
où elles apparaissent, avec le **pourquoi** avant le **comment**. Il reprend
aussi les commandes réellement exécutées et les résultats obtenus, pour que tu
puisses réviser sans rouvrir les énoncés.

| Chapitre | Notions | TP concerné |
|---|---|---|
| 1–3 | Big Data, chaîne de traitement, environnement Docker | tous |
| 4 | HDFS : NameNode, DataNode, blocs, réplication | TP01, TP03 |
| 5 | MapReduce : Map, Shuffle, Reduce, WordCount | TP01 |
| 6 | YARN : ResourceManager, NodeManager, applications | TP01 |
| 7 | Hadoop Streaming : Mapper/Reducer Python | TP02 |
| 8 | NoSQL et MongoDB : documents, CRUD, index, agrégation | TP04 |
| 9 | Chaîne complète Hadoop → Python → MongoDB | TP02 → TP04 |
| 10–13 | Synthèse, mémo, glossaire, questions de révision | tous |

---

## 1. Le fil rouge : une chaîne Big Data complète

Les quatre TP racontent **une seule histoire** : analyser les journaux HTTP du
serveur web du Kennedy Space Center de la NASA (juillet 1995), d'abord avec
Hadoop, puis avec MongoDB.

[![Pipeline Hadoop : archive NASA, fichier local Ubuntu, entrée HDFS, job MapReduce orchestré par YARN, sortie HDFS, import MongoDB et requêtes](schemas/pipeline-hadoop.png)](schemas/pipeline-hadoop.svg)

*Figure 1 — Le pipeline complet des TP. En vert, le chemin principal des données ; en violet, le stockage ; les flèches grises sont les transferts. Les commandes exactes sont indiquées sous chaque étape. Cliquer sur l'image pour ouvrir la version vectorielle.*

Les trois briques et leur rôle, à retenir dès maintenant :

| Brique | Rôle | Ne fait **pas** |
|---|---|---|
| **HDFS** | stocker les fichiers en blocs répartis | calculer |
| **MapReduce** | calculer en parallèle (Map puis Reduce) | stocker durablement |
| **YARN** | attribuer les ressources et suivre les jobs | calculer ni stocker |
| **MongoDB** | stocker des documents et répondre à des requêtes interactives | faire du calcul batch massif |

> **Phrase clé du TP01 :** « HDFS n'a pas compté les mots : il a stocké les
> données et le résultat. MapReduce a réalisé le comptage. YARN a géré
> l'exécution et les ressources. »

---

## 2. Qu'est-ce que le Big Data ?

### 2.1 Les caractéristiques

Le Big Data désigne des données qu'un seul ordinateur ne peut plus traiter
confortablement avec les outils classiques. On résume souvent par des « V » :

- **Volume** : ici 205 Mo décompressés, près de **1,9 million de lignes** ;
  à l'échelle réelle, des téraoctets.
- **Vélocité** : les journaux arrivent en continu ; le traitement doit suivre.
- **Variété** : texte semi-structuré (journaux), TSV, JSON, données binaires.
- **Véracité** : lignes incomplètes, tailles `-`, codes d'erreur, doublons.
- **Valeur** : ce qui intéresse le métier (pages populaires, codes 404, pics
  de trafic) n'est pas visible directement dans le fichier brut.

### 2.2 Pourquoi distribuer ?

Un seul serveur a trois limites : **stockage**, **mémoire** et **temps de
calcul**. La réponse du Big Data est le **passage à l'échelle horizontal** :
au lieu d'acheter une machine plus grosse (*scale up*), on ajoute plusieurs
machines ordinaires (*scale out*). Cela impose trois problèmes à résoudre :

1. **Où stocker ?** → un système de fichiers distribué : **HDFS**.
2. **Comment calculer ?** → un modèle de calcul parallèle : **MapReduce**.
3. **Qui distribue le travail ?** → un gestionnaire de ressources : **YARN**.

### 2.3 Local vs distribué

Dans les TP, le cluster est **pseudo-distribué** : tous les démons tournent
dans **un seul conteneur**, mais ils communiquent comme sur un vrai cluster
(SSH local, ports réseau, blocs, réplication). C'est le meilleur compromis
pédagogique : les commandes et les concepts sont identiques, sans gérer
plusieurs machines.

---

## 3. L'environnement des TP (Docker)

Les TP ne tournent pas directement dans une VM Ubuntu avec `systemctl` : tout
est fourni par **deux conteneurs Docker** indépendants.

| Conteneur | Image | Contenu | Ports |
|---|---|---|---|
| `tp-hadoop` | `apache/hadoop:3.5.0` + config | HDFS, YARN, MapReduce, Python 3 | 9870, 9864, 8088, 8042 |
| `tp04-mongo` | `mongo:8.0` + Python 3 | `mongod`, `mongosh`, `mongoimport` | 27017 |

### 3.1 Les commandes `make`

```bash
make hadoop-up       # démarre Hadoop (HDFS + YARN)
make hadoop-shell    # shell dans le conteneur Hadoop
make hadoop-status   # état + jps
make hadoop-logs     # journaux
make hadoop-down     # arrêt propre
make hadoop-reset    # arrêt + suppression des données HDFS

make up              # démarre MongoDB
make shell           # shell dans le conteneur MongoDB
make ping            # test de connexion : { ok: 1 }
make down            # arrêt (données conservées)
make reset           # arrêt + suppression des données MongoDB
```

### 3.2 Les différences avec un TP « VM »

| Commande du PDF | Dans l'environnement Docker |
|---|---|
| `start-dfs.sh` / `start-yarn.sh` | déjà exécutés au démarrage du conteneur |
| `sudo systemctl start mongod` | inutile : MongoDB démarre avec le conteneur |
| `~` = `/home/vboxuser` | `~` = dossier du projet (`/home/ubuntu` ou `/travail`) |
| `sudo systemctl ...` | sans objet (pas de systemd dans un conteneur) |

Le dossier du projet est **monté** dans le conteneur : les fichiers créés
apparaissent sur le disque, et les données HDFS/MongoDB sont conservées dans
`.data/hadoop/` et `.data/mongo/`. `make hadoop-reset` ou `make reset` sont
donc **irréversibles** pour les données concernées.

### 3.3 Interfaces web

| Service | URL |
|---|---|
| NameNode HDFS | http://localhost:9870 |
| ResourceManager YARN | http://localhost:8088 |
| DataNode | http://localhost:9864 |
| NodeManager | http://localhost:8042 |

Les liens affichés par Hadoop contiennent souvent le nom `hadoop` ; depuis le
navigateur de la machine hôte, il faut le remplacer par `localhost`.

---

## 4. HDFS — Hadoop Distributed File System

### 4.1 À quoi sert HDFS ?

HDFS est un **système de fichiers distribué** : il donne l'illusion d'un seul
disque alors que les données sont réparties sur plusieurs machines. Il est
conçu pour :

- de **très gros fichiers** (bien plus gros qu'un disque) ;
- des **écritures séquentielles** et des lectures massives ;
- la **tolérance aux pannes** grâce à la réplication ;
- le **traitement en localité de données** : calculer là où sont les blocs.

Il est **moins adapté** aux petits fichiers nombreux (chaque fichier pèse sur
le NameNode) et aux modifications aléatoires d'un fichier (on ne réécrit pas
un bloc, on réécrit un fichier).

### 4.2 Architecture : les trois démons

| Composant | Rôle | Analogie |
|---|---|---|
| **NameNode** | garde les **métadonnées** : noms, chemins, permissions, liste des blocs, emplacements | le catalogue de la bibliothèque |
| **DataNode** | stocke les **blocs** réels | les rayonnages |
| **SecondaryNameNode** | fusionne périodiquement `fsimage` et `edits` (checkpoint) | un archiviste, **pas** un secours |
| **Client HDFS** | demande les métadonnées, lit/écrit les blocs | le lecteur |

[![Architecture HDFS : le client interroge le NameNode pour les métadonnées, puis lit les blocs directement sur les DataNodes ; trois DataNodes montrent deux copies de chaque bloc](schemas/hdfs-architecture.png)](schemas/hdfs-architecture.svg)

*Figure 2 — Architecture HDFS. Le NameNode ne transporte pas les données : il renvoie les emplacements des blocs, et le client lit ou écrit directement sur les DataNodes. Le schéma montre un exemple à trois DataNodes avec une réplication de 2 ; dans le TP, un seul DataNode est disponible, donc la réplication réelle vaut 1.*

Point souvent mal compris : le **SecondaryNameNode n'est pas un NameNode de
secours**. Il ne prend pas le relais en cas de panne ; il allège le NameNode en
compactant son journal. Une vraie haute disponibilité du NameNode demande une
configuration *HA* avec *Standby NameNode*, hors programme de ces TP.

Le NameNode ne transporte **jamais** les données : il indique seulement où
sont les blocs. Le client lit ensuite directement auprès des DataNodes.

### 4.3 Les blocs

HDFS découpe chaque fichier en **blocs** de taille fixe (par défaut **128 Mio**
dans Hadoop 3). Pourquoi découper ?

- un bloc tient sur un disque et peut être traité indépendamment ;
- la réplication se fait **bloc par bloc**, pas fichier par fichier ;
- un gros fichier peut être plus grand que n'importe quel disque ;
- le calcul peut être envoyé **au plus près** d'un bloc.

Chaque bloc est identifié par un **bloc ID** et stocké comme un fichier local
sur le disque du DataNode. La **dernière tranche** est plus petite : un fichier
de 10 Mio avec des blocs de 4 Mio donne **4 + 4 + 2 Mio**, donc **3 blocs**, et
non 2,5.

> **Calcul du TP03 :** `divmod(10485760, 4194304)` renvoie `(2, 2097152)` :
> 2 blocs pleins de 4 Mio + 1 bloc de 2 Mio.

### 4.4 La réplication

Chaque bloc est copié `dfs.replication` fois (valeur par défaut : 3). Cela
protège contre la panne d'un disque, d'un serveur ou d'un rack, et permet de
lire un autre exemplaire si une copie est inaccessible.

- **Sur un seul DataNode**, HDFS ne peut pas placer deux copies sur deux
  machines : le facteur **demandé** peut valoir 2, mais le facteur **réel** sera
  1. C'est la différence entre la cible (`hdfs dfs -stat %r`) et ce que
  `fsck` constate réellement.
- La **politique de rack** place les copies sur des racks différents quand
  c'est possible, pour survivre à la panne d'un rack entier.

### 4.5 Écriture et lecture, étape par étape

**Écriture (`put`) :**

1. Le client demande au NameNode de créer le fichier.
2. Le NameNode choisit les DataNodes qui recevront chaque bloc.
3. Le client découpe et envoie les blocs ; les DataNodes se répliquent en
   chaîne.
4. Le NameNode enregistre les métadonnées (bloc → emplacements).

**Lecture (`cat`, `get`) :**

1. Le client demande au NameNode les emplacements des blocs.
2. Le NameNode renvoie les métadonnées.
3. Le client lit les blocs auprès des DataNodes les plus proches et
   reconstitue le fichier dans l'ordre.

C'est pour cela qu'un fichier découpé en blocs peut être récupéré **octet pour
octet identique** : le découpage est interne à HDFS, la reconstitution est
transparente.

### 4.6 Les commandes HDFS à connaître

| Commande | Rôle |
|---|---|
| `hdfs dfs -mkdir -p /chemin` | crée un dossier (et ses parents) |
| `hdfs dfs -put fichier /dest/` | copie local → HDFS (le local reste) |
| `hdfs dfs -get /src fichier` | copie HDFS → local |
| `hdfs dfs -ls -h /chemin` | liste avec tailles lisibles |
| `hdfs dfs -du -h /chemin` | taille logique + espace consommé par les copies |
| `hdfs dfs -cat /chemin/f` | affiche le contenu |
| `hdfs dfs -stat '%n %b %o %r' /f` | nom, taille, taille de bloc, réplication |
| `hdfs fsck /chemin -files -blocks -locations` | vérifie et détaille les blocs |
| `hdfs dfs -rm -r -f /chemin` | supprime récursivement, sans erreur si absent |
| `hdfs dfs -getmerge /sortie/part-* local.tsv` | concatène les parties en un fichier local |
| `hdfs dfsadmin -report` | capacité, DataNodes vivants |
| `hdfs getconf -confKey fs.defaultFS` | URI par défaut (`hdfs://...` ou `file:///`) |

`fsck` affiche notamment :

- **Total size** : taille des données examinées ;
- **Total blocks** : nombre de blocs ;
- **Default replication factor** : facteur demandé par la configuration ;
- **Average block replication** : facteur réellement constaté ;
- **HEALTHY** : tous les blocs nécessaires sont présents.

### 4.7 Ce qui a été fait au TP01

1. Télécharger `NASA_access_log_Jul95.gz` (~20,7 Mo), le décompresser
   (~205 Mo), compter les lignes avec `wc -l`.
2. Vérifier HDFS/YARN avec `jps` (les démons sont déjà démarrés dans le
   conteneur) : `NameNode`, `DataNode`, `SecondaryNameNode`,
   `ResourceManager`, `NodeManager`.
3. Créer `/user/$USER/tp_nasa/input`, puis `hdfs dfs -put` le journal.
4. Examiner les blocs avec `hdfs fsck ... -files -blocks -locations` :
   avec ~205 Mo et des blocs de 128 Mio, on obtient **2 blocs** ; sur un
   cluster à un seul DataNode, la réplication réelle est 1.
5. Lancer WordCount, lire `_SUCCESS` et `part-r-00000`, copier le résultat
   avec `-get`.

### 4.8 Le TP03 en détail : mesurer les blocs

Le TP03 isole la notion de bloc en créant deux extraits :

```bash
head -n 1000 "$SOURCE" > nasa_1000_lignes.log     # 1 000 lignes
head -c 10485760 "$SOURCE" > nasa_10_mio.log      # exactement 10 Mio
```

`head -c` s'arrête sur un nombre d'octets : la dernière ligne peut être
**coupée**. C'est volontaire, car on étudie la taille des blocs, pas le contenu.

Dépôt avec une taille de bloc imposée pour **ce dépôt seulement** :

```bash
DOSSIER="/user/$USER/tp03_nasa_$(date +%Y%m%d_%H%M%S)"
hdfs dfs -mkdir -p "$DOSSIER"
hdfs dfs -D dfs.blocksize=4194304 -D dfs.replication=1 \
  -put nasa_1000_lignes.log nasa_10_mio.log "$DOSSIER/"
```

- `-D dfs.blocksize=4194304` : 4 Mio par bloc.
- `-D dfs.replication=1` : une seule copie.
- Les `-D` sont **locaux à la commande** : ils ne modifient ni le fichier
  d'origine, ni la configuration du cluster.

Résultat attendu :

| Fichier | Taille | Blocs avec 4 Mio |
|---|---|---|
| `nasa_1000_lignes.log` | < 4 Mio | **1 bloc** |
| `nasa_10_mio.log` | 10 485 760 octets | **3 blocs** : 4 Mio + 4 Mio + 2 Mio |

Vérifications :

```bash
hdfs dfs -stat '%n | taille=%b | bloc=%o | rep=%r' "$DOSSIER/*"
hdfs dfs fsck "$DOSSIER" -files -blocks -locations
```

`%b` = taille en octets, `%o` = taille de bloc prévue, `%r` = réplication
demandée. `fsck` donne les **longueurs réelles** et les **DataNodes**.

Puis lecture et comparaison :

```bash
hdfs dfs -cat "$DOSSIER/nasa_1000_lignes.log" | head -n 3
hdfs dfs -get "$DOSSIER/nasa_10_mio.log" copie_hdfs_10_mio.log
cmp nasa_10_mio.log copie_hdfs_10_mio.log
echo $?
```

`cmp` compare octet par octet : code **0** = identiques, **1** = différents,
**> 1** = erreur d'accès. Le fichier récupéré est identique malgré le
découpage, car HDFS conserve l'ordre et la longueur exacte de chaque bloc.

### 4.9 Le scénario de panne du TP03

Trois serveurs A, B (rack 1) et C (rack 2), réplication **2** :

| Bloc | A (rack 1) | B (rack 1) | C (rack 2) |
|---|---|---|---|
| Bloc 1 | copie | — | copie |
| Bloc 2 | — | copie | copie |
| Bloc 3 | copie | — | copie |

1. **C tombe** : les blocs 1 et 3 gardent la copie de A ; le bloc 2 garde
   celle de B. Le fichier reste **lisible en entier**, mais le facteur réel
   n'est plus que **1** pour chaque bloc : HDFS est en **sous-réplication** et
   recrée des copies sur les nœuds encore disponibles (ici A et B).
2. **Tout le rack 1 tombe** (A et B) : C possède les blocs 1, 2 et 3 → le
   fichier reste lisible, avec une seule copie par bloc.
3. **A et C tombent** : B ne possède que le bloc 2 → les blocs 1 et 3 sont
   **perdus**, le fichier est **partiellement illisible**. C'est exactement
   le cas que la réplication sur des racks différents cherche à éviter.

[![Scénario de perte d'un DataNode : C tombe puis le rack 1 puis A et C ; les blocs 1 et 3 finissent perdus](schemas/hdfs-panne.png)](schemas/hdfs-panne.svg)

*Figure 3 — Les trois scénarios du TP03 (schéma de réflexion : aucun service n'est arrêté). En vert, un fichier encore lisible ; en rouge, la perte des blocs 1 et 3 quand A et C tombent. Les deux premières pannes laissent le fichier lisible avec une seule copie par bloc ; la troisième entraîne une perte de données.*

Sur la VM à un seul DataNode, demander `dfs.replication=2` ne crée pas deux
copies : `-stat` montre la **cible** 2, `fsck` montre la **réalité** 1. Un
facteur demandé n'est pas une garantie physique.

---

## 5. MapReduce — le calcul distribué

### 5.1 Le modèle en deux temps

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

### 5.2 WordCount, pas à pas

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

[![Phases MapReduce : trois Mappers traitent trois splits en parallèle, le shuffle partitionne et trie les paires, un Reducer additionne les valeurs](schemas/mapreduce-phases.png)](schemas/mapreduce-phases.svg)

*Figure 4 — Détail des phases. Les trois Mappers travaillent en parallèle sur des splits différents ; le shuffle rapproche les paires de même clé et les trie ; le Reducer reçoit les valeurs contiguës et produit un total par clé. Le nombre de Mappers dépend du nombre de splits : trois sont représentés pour illustrer le parallélisme, et le token `200` avec la valeur 98 765 sont illustratifs.*

Le TP01 utilise le WordCount **fourni** dans
`hadoop-mapreduce-examples-*.jar` ; le TP02 réécrit ce mécanisme en Python.

### 5.3 Shuffle et Sort : le cœur caché

Le **shuffle** est l'étape la plus coûteuse : les sorties des Mappers sont
triées localement, partitionnées par clé, puis transférées aux Reducers. Chaque
Reducer reçoit **toutes les valeurs d'une même clé**, contiguës et triées.
C'est ce contrat qui permet au Reducer de sommer sans garder toute la mémoire :
il traite les clés une par une.

Avec plusieurs Reducers, un **partitioner** (par défaut `hash(key) % nb`) décide
quel Reducer reçoit quelle clé. Avec un seul Reducer, tout arrive au même
endroit, ce qui est le cas des TP.

### 5.4 Lancer un job et lire les compteurs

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

### 5.5 Les fichiers de sortie

| Fichier | Rôle |
|---|---|
| `_SUCCESS` | fichier vide : le job s'est terminé correctement |
| `part-r-00000` | résultat du premier Reducer (`r` = reduce) |
| `part-m-00000` | résultat d'un Map-only job (`m` = map), sans Reduce |

Le nombre de fichiers `part-r-*` correspond au nombre de Reducers.

### 5.6 Les limites de WordCount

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

## 6. YARN — le chef d'orchestre

### 6.1 Les composants

| Composant | Rôle |
|---|---|
| **ResourceManager (RM)** | reçoit les demandes, arbitre les ressources du cluster |
| **NodeManager (NM)** | surveille les ressources d'un nœud, lance les conteneurs |
| **ApplicationMaster (AM)** | un par application : négocie les conteneurs, suit les tâches |
| **Conteneur** | unité d'allocation (CPU, mémoire) où tourne une tâche |

YARN **ne calcule pas** : il réserve des ressources et surveille. Le calcul est
fait par les tâches Map/Reduce (ou par n'importe quel autre framework :
Spark, Flink…).

### 6.2 Cycle de vie d'une application

```
Client → RM : soumission
RM     → NM : lance un conteneur pour l'ApplicationMaster
AM     → RM : demande des conteneurs (Maps, Reduces)
RM     → AM : attribue des conteneurs sur les nœuds
AM     → NM : lance les tâches
... exécution, suivi, reprise en cas d'échec ...
AM     → RM : termine ; état FINISHED + final status SUCCEEDED
```

États possibles : `NEW`, `SUBMITTED`, `ACCEPTED`, `RUNNING`, `FINISHED`,
`FAILED`, `KILLED`. Un job réussi est **`FINISHED`** avec
**`SUCCEEDED`**.

### 6.3 Suivre un job

```bash
jps                                  # démons Java en cours
yarn node -list                      # NodeManagers enregistrés
yarn application -list               # applications actives
yarn application -list -appStates ALL # actives + terminées
yarn logs -applicationId application_...  # journaux d'une application
```

Interface web : **http://localhost:8088** (identifiant, nom, utilisateur,
état, progression, durée). L'identifiant `application_<timestamp>_<num>` est
affiché au lancement ; il permet de retrouver le job partout.

---

## 7. Hadoop Streaming — écrire MapReduce en Python

### 7.1 Le principe

Hadoop Streaming permet d'utiliser **n'importe quel exécutable** comme Mapper
ou Reducer, à condition de respecter un contrat simple :

```
Mapper :  lit des lignes sur stdin  →  écrit "clé<TAB>valeur" sur stdout
Reducer : lit des lignes triées par clé sur stdin  →  écrit le résultat
```

Hadoop fournit le tri et le regroupement ; le programme n'a pas à gérer la
distribution, les fichiers ni les pannes.

### 7.2 Le contrat clé/valeur

- La **clé** et la **valeur** sont séparées par une **tabulation** (`\t`).
- Le Mapper peut émettre **plusieurs** paires par ligne, ou **aucune**.
- Le Reducer reçoit les clés **triées et contiguës**.
- Une valeur textuelle doit être convertie (`int`) pour être additionnée.

### 7.3 Le Reducer générique du TP02

`tp_streaming_codes/reducer_somme.py` :

```python
#!/usr/bin/env python3
import sys

sys.stdin.reconfigure(errors="replace")

cle_courante = None
total = 0

for ligne in sys.stdin:
    cle, valeur = ligne.rstrip("\n").split("\t", 1)
    if cle != cle_courante:
        if cle_courante is not None:
            print(f"{cle_courante}\t{total}")
        cle_courante = cle
        total = 0
    total += int(valeur)

if cle_courante is not None:
    print(f"{cle_courante}\t{total}")
```

Décryptage :

- `split("\t", 1)` coupe à la **première** tabulation : la valeur peut
  contenir des tabulations sans casser le découpage.
- `int(valeur)` convertit le texte en entier.
- Quand la clé change, on **écrit le total précédent** puis on repart de zéro.
- Le `if` final est indispensable : sans lui, le **dernier groupe** ne serait
  jamais affiché.
- `errors="replace"` évite un plantage sur les octets non UTF-8 de l'ancien
  journal NASA (les caractères invalides sont remplacés, le fichier reste
  intact).

Ce même Reducer sert à **toutes** les analyses : il ne connaît ni le journal,
ni la signification de la clé. Il additionne, c'est tout.

### 7.4 Tester localement avant de lancer Hadoop

Le réflexe à garder : **tester le pipeline sur un petit extrait**, sans
Hadoop.

```bash
python3 mapper_codes.py < echantillon.log | LC_ALL=C sort | python3 reducer_somme.py
```

- `|` relie la sortie d'une commande à l'entrée de la suivante ;
- `LC_ALL=C sort` trie selon l'ordre **octet par octet**, le même ordre que
  Hadoop, et rend les clés identiques contiguës ;
- sans tri, un code peut apparaître dans plusieurs groupes si ses occurrences
  ne se suivent pas, et le Reducer produirait plusieurs totaux partiels.

`LC_ALL=C` fixe aussi la locale anglaise utilisée plus tard par la conversion
Python (`tsv_vers_json.py`) pour reconnaître `Jul` comme mois anglais,
indépendamment de la locale de la machine.

### 7.5 Lancer le job complet

```bash
STREAMING_JAR=$(find "$HADOOP_HOME/share/hadoop/tools/lib" \
  -type f -name 'hadoop-streaming-*.jar' -print -quit)

BASE="/user/$USER/tp_nasa/tp02_$(date +%Y%m%d_%H%M%S)"
hdfs dfs -mkdir -p "$BASE"

job_nasa() {
  hadoop jar "$STREAMING_JAR" \
    -files "$1,reducer_somme.py" \
    -mapper "python3 $1" \
    -reducer "python3 reducer_somme.py" \
    -input "$ENTREE" -output "$2"
}

job_nasa mapper_codes.py "$BASE/codes_http"
```

- `-files` **distribue** les scripts sur les nœuds qui exécutent les tâches ;
  sans cela, `python3 mapper.py` échouerait car le fichier n'existe pas sur le
  nœud distant.
- `-mapper` / `-reducer` donnent la commande complète à exécuter.
- `-input` est le fichier HDFS complet ; `-output` est un dossier **neuf**.
- `BASE` daté permet de **conserver** chaque essai au lieu de l'écraser.

### 7.6 Les cinq Mappers du TP02

#### a) Codes HTTP — `mapper_codes.py`

```python
motif = re.compile(r'"\s+([1-5][0-9]{2})\s+(?:[0-9]+|-)\s*$')
```

- `"` : le guillemet fermant de la requête ;
- `\s+` : des espaces ;
- `([1-5][0-9]{2})` : un code à trois chiffres de **100 à 599** (groupe 1) ;
- `\s+` : des espaces ;
- `(?:[0-9]+|-)` : une taille en octets **ou** un tiret (taille inconnue) ;
- `\s*$` : fin de ligne.

Le `(?:...)` est un groupe **non capturant** : il sert au motif mais n'est pas
récupéré. Une ligne sans code valide ne produit **aucune** paire. Une taille
`-` n'empêche pas de compter le code.

#### b) Requêtes par jour — `mapper_jour.py`

```python
motif = re.compile(
    r'\[([0-9]{2}/[A-Za-z]{3}/[0-9]{4}):'
    r'([01][0-9]|2[0-3]):'
)
```

- groupe 1 : `01/Jul/1995` (jour/mois/année) ;
- groupe 2 : l'heure `00` à `23` ;
- la clé émise est le **groupe 1**, la valeur `1`.

#### c) Requêtes par heure — `mapper_heure.py`

Même motif, mais la clé est le **groupe 2** :

```python
cle = resultat.group(2)
```

`18` regroupe donc toutes les requêtes de **18:00 à 18:59**, tous les jours
confondus.

#### d) URL les plus demandées — `mapper_url.py`

```python
motif = re.compile(r'"[A-Z]+\s+([^"\s]+)')
```

- `"` : début de la requête ;
- `[A-Z]+` : la méthode (`GET`, `POST`…) ;
- `\s+` : espaces ;
- `([^"\s]+)` : la cible jusqu'au prochain espace ou guillemet.

`/b` et `/b?mode=1` restent **deux clés distinctes** : le Mapper ne normalise
pas les paramètres.

#### e) Volume par jour — `mapper_volume.py`

Deux motifs : l'un récupère la date, l'autre la fin de ligne
`" code taille`. La valeur émise est la **taille en octets**, pas `1`. Le
Reducer additionne donc des octets.

```python
if taille != "-":
    print(f"{date.group(1)}\t{taille}")
```

Un `0` est une taille **connue** et reste dans la somme ; un `-` signifie
« inconnu » et est ignoré. Le résultat mesure uniquement les octets
**renseignés**.

### 7.7 Lire et interpréter les résultats

Lister et trier :

```bash
hdfs dfs -ls "$BASE/codes_http"
hdfs dfs -cat "$BASE/codes_http/part-*" | sort -k1,1n
hdfs dfs -cat "$BASE/codes_http/part-*" | sort -k2,2nr | head -n 5
```

- `part-*` évite de lire `_SUCCESS` ;
- `sort -k2,2nr` : deuxième colonne, numérique, ordre inverse ;
- `head -n 5` : top 5 ;
- `awk '{s += $2} END {print s+0}'` : somme de tous les effectifs (pas
  seulement du top 5).

Interprétation des codes :

| Code | Sens |
|---|---|
| `200` | requête réussie |
| `304` | ressource non modifiée : le client réutilise sa copie |
| `404` | ressource introuvable |
| `5xx` | erreur côté serveur |

Points d'interprétation importants :

- **Une requête n'est pas une visite** : une page HTML peut entraîner des
  dizaines de requêtes (images, CSS, JS).
- **Une URL n'est pas une page** : `/images/logo.gif` est une ressource
  statique, pas un contenu éditorial.
- Les robots et les erreurs sont comptés comme les autres requêtes.
- `Date` est écrite `JJ/Mois/AAAA` : le tri lexical n'est chronologique que
  dans un même mois. Pour plusieurs mois, il faut `AAAA-MM-JJ`.
- L'heure du journal est en fuseau `-0400` ; le Mapper ne convertit pas en UTC.
- La somme **par jour** et la somme **par heure** doivent être **égales** :
  les deux Mappers retiennent les mêmes lignes, seule la clé change.
- `Map output records` diffère selon le Mapper : le filtre des codes est plus
  strict que celui des dates, par exemple.

Résultat réel du job `par_jour` sur le fichier complet (TP04, exercice 9) :

```
28 jours, total 1 891 714 requêtes
minimum 27 121, maximum 134 203
```

Le journal de juillet 1995 contient les jours **1 à 28**, d'où 28 groupes.

---

## 8. NoSQL et MongoDB

### 8.1 Pourquoi une base NoSQL après Hadoop ?

Hadoop est excellent pour le **batch** : traiter une fois 205 Mo et produire un
résultat. Mais un tableau de bord doit ensuite **filtrer, trier et interroger**
ce résultat en millisecondes. Relancer un job MapReduce pour chaque clic n'a
aucun sens. MongoDB apporte la couche **interactive** :

| Besoin | Outil |
|---|---|
| traiter tout le journal une fois | Hadoop MapReduce / Streaming |
| chercher le 4 juillet, trier les jours chargés, agréger | MongoDB |

### 8.2 Le modèle documentaire

MongoDB est une base **orientée documents** :

- une **base** contient des **collections** ;
- une **collection** contient des **documents** ;
- un **document** est un objet JSON/BSON (champs, valeurs, sous-documents,
  tableaux).

| SQL | MongoDB |
|---|---|
| table | collection |
| ligne | document |
| colonne | champ |
| clé primaire | `_id` (unique, indexé automatiquement) |
| `SELECT ... WHERE ...` | `find({...}, {...})` |
| `ORDER BY` / `LIMIT` | `.sort()` / `.limit()` |
| `GROUP BY` + agrégats | pipeline `aggregate` |

Un document du TP :

```json
{"_id": "1995-07-01", "jour": "1995-07-01", "requetes": 1050}
```

`_id` est **unique** dans la collection. Ici, on choisit la date comme
identifiant : cela rend l'import **idempotent** (rejouer le même fichier ne
crée pas de doublon).

### 8.3 JSON, JSONL et BSON

- **JSON** : texte, un objet.
- **JSONL** (JSON Lines) : **un objet JSON par ligne**, sans tableau
  englobant. C'est le format attendu par `mongoimport` pour un flux.
- **BSON** : représentation binaire utilisée en interne par MongoDB ; elle
  ajoute des types (dates, entiers 32/64 bits, ObjectId, binaire…).

Attention aux **types** : `1050` (nombre) et `"1050"` (chaîne) ne se comparent
pas de la même façon. Le script Python écrit bien un entier.

### 8.4 Serveur, client et outils

| Outil | Rôle |
|---|---|
| `mongod` | le **serveur** (écoute sur `127.0.0.1:27017`) |
| `mongosh` | le **client interactif** (shell JavaScript) |
| `mongoimport` | importe un fichier JSON/CSV/TSV |
| `mongoexport` | exporte une collection |

Test de vie :

```bash
mongosh "mongodb://127.0.0.1:27017" --quiet --eval 'db.runCommand({ ping: 1 })'
# { ok: 1 }
```

`--eval` exécute une instruction puis quitte ; `--quiet` réduit les messages.

### 8.5 Préparer les données : TSV → JSONL

Le TP02 produit un **TSV** : une ligne `date<TAB>compteur`. Pour MongoDB, on
veut un **document par jour**. Le script `tsv_vers_json.py` fait la conversion.

```python
source, sortie = map(Path, sys.argv[1:])
documents = {}
for numero, ligne in enumerate(source.read_text().splitlines(), 1):
    try:
        date_nasa, valeur = ligne.split("\t")
        jour = datetime.strptime(date_nasa, "%d/%b/%Y").date().isoformat()
        requetes = int(valeur)
        if requetes < 0 or jour in documents:
            raise ValueError("jour répété ou compteur négatif")
    except ValueError as erreur:
        raise SystemExit(f"Ligne {numero} : {erreur}") from erreur
    documents[jour] = {"_id": jour, "jour": jour, "requetes": requetes}
```

Décryptage :

- `sys.argv[1:]` : les deux chemins passés en argument (source, sortie) ;
- `splitlines()` : découpe en lignes sans garder `\n` ;
- `split("\t")` : sépare date et compteur ;
- `strptime(..., "%d/%b/%Y")` : lit `01/Jul/1995` (mois abrégé anglais) ;
- `.date().isoformat()` : convertit en `1995-07-01`, format **triable** ;
- `int(valeur)` : garantit un nombre ;
- les contrôles refusent un compteur négatif ou un jour en double ;
- `documents[jour] = ...` : le dictionnaire garantit l'unicité ;
- `json.dumps(d)` : une ligne JSON par document (JSONL).

Exécution :

```bash
LC_ALL=C python3 tsv_vers_json.py trafic.tsv trafic.jsonl
# 6 documents générés
# Total : 8600
```

`LC_ALL=C` est indispensable pour que `%b` reconnaisse `Jul` en anglais.

### 8.6 Importer dans MongoDB

```bash
mongoimport --uri mongodb://127.0.0.1:27017/ismagi_tp04 \
  --collection trafic_exercice --file trafic.jsonl \
  --mode upsert --stopOnError
```

- l'URI contient le **serveur**, le **port** et la **base** (`ismagi_tp04`) ;
- `--collection` choisit la collection ;
- `--file` lit le JSONL local ;
- `--mode upsert` : insère si `_id` absent, **remplace** sinon → rejouable
  sans doublon ;
- `--stopOnError` : arrête à la première erreur, **sans annuler** les
  écritures déjà faites.

Vérifications dans `mongosh` :

```javascript
db.getName()                          // ismagi_tp04
show collections                      // trafic_exercice
db.trafic_exercice.countDocuments({}) // 6
db.trafic_exercice.findOne({ _id: "1995-07-01" })
// { _id: '1995-07-01', jour: '1995-07-01', requetes: 1050 }
```

### 8.7 CRUD : créer, lire, modifier, supprimer

```javascript
db.manipulations.insertOne({
  _id: "jour-demo", jour: "1995-07-01", requetes: 1050
})

db.manipulations.findOne({ _id: "jour-demo" })

db.manipulations.updateOne(
  { _id: "jour-demo" }, { $set: { requetes: 1100 } }
)

db.manipulations.deleteOne({ _id: "jour-demo" })
db.manipulations.findOne({ _id: "jour-demo" })   // null
```

- `insertOne` crée la collection implicitement si besoin ;
- `$set` modifie **un champ** sans réécrire tout le document ;
- `matchedCount` = documents trouvés par le filtre ;
- `modifiedCount` = documents **réellement changés**. Si on remet la même
  valeur, `matchedCount` vaut 1 mais `modifiedCount` vaut 0 : MongoDB ne
  réécrit pas un document identique ;
- `deleteOne` supprime **le premier** document correspondant ;
- `findOne` renvoie `null` quand il n'y a plus rien.

### 8.8 Filtrer, projeter, trier

```javascript
db.trafic_exercice.find(
  { jour: "1995-07-04" },
  { _id: 0, jour: 1, requetes: 1 }
)
```

- Le **premier objet** est le **filtre** (équivalent du `WHERE`).
- Le **second** est la **projection** : `1` inclut, `0` exclut ; on ne peut
  pas mélanger inclusion et exclusion, sauf pour `_id`.
- `$gte` signifie « supérieur ou égal » ; il existe `$gt`, `$lt`, `$lte`,
  `$ne`, `$in`, etc.

```javascript
db.trafic_exercice.find(
  { requetes: { $gte: 1500 } },
  { _id: 0, jour: 1, requetes: 1 }
).sort({ requetes: -1, jour: 1 }).limit(3)
```

- `requetes: -1` : ordre décroissant ;
- `jour: 1` : départage les égalités par ordre croissant ;
- `limit(3)` : trois résultats au plus.

Résultats du TP :

| Requête | Résultat |
|---|---|
| jour = 4 juillet | `1995-07-04`, 2200 |
| ≥ 1500, top 3 | 04 (2200), 03 (1900), 06 (1750) |
| ≥ 1800 | 04 (2200), 03 (1900) → **2 jours** |
| les 2 moins chargés | 02 (750), 05 (950) |

### 8.9 Les index et `explain`

Sans index, MongoDB doit **parcourir tous les documents** (*collection scan*).
Avec un index sur `jour`, il va **directement** au bon document.

```javascript
var filtre = { jour: "1995-07-04" }

var avant = db.trafic_exercice.find(filtre).hint({ $natural: 1 })
avant.explain("executionStats").executionStats.totalDocsExamined   // 6

db.trafic_exercice.createIndex({ jour: 1 })

var apres = db.trafic_exercice.find(filtre).hint({ jour: 1 })
apres.explain("executionStats").executionStats.totalDocsExamined   // 1
```

- `hint({ $natural: 1 })` **force** le parcours naturel ;
- `hint({ jour: 1 })` **force** l'index ;
- `explain("executionStats")` montre le plan et le travail effectué ;
- `totalDocsExamined` : nombre de documents lus. **6 → 1** prouve l'utilité de
  l'index.

Pourquoi comparer les documents examinés plutôt que le temps ? Sur **six**
documents, la mesure de temps est noyée dans le bruit (millisecondes). Le
nombre de documents examinés est un indicateur **stable** qui montre le coût
algorithmique, et qui devient décisif sur des millions de documents.

Un index n'est pas gratuit : il occupe de l'espace disque et doit être mis à
jour à chaque écriture. Il faut donc indexer les champs réellement utilisés
dans les filtres et les tris.

### 8.10 Le pipeline d'agrégation

`aggregate` enchaîne des **étapes**, comme un pipeline Unix :

```javascript
db.trafic_exercice.aggregate([
  { $group: {
      _id: null,
      jours:   { $sum: 1 },
      total:   { $sum: "$requetes" },
      minimum: { $min: "$requetes" },
      maximum: { $max: "$requetes" }
  } },
  { $project: { _id: 0 } }
])
```

- `$group` regroupe ; `_id: null` met **tous** les documents dans un seul
  groupe.
- `$sum: 1` compte les documents (nombre de jours).
- `$sum: "$requetes"` additionne le **champ** `requetes` (le `$` indique un
  chemin de champ, pas une chaîne).
- `$min` / `$max` donnent les extrêmes.
- `$project: { _id: 0 }` masque l'identifiant de groupe.

Résultat : **6 jours, 8 600 requêtes, minimum 750, maximum 2 200**.

Avec un filtre en première étape :

```javascript
db.trafic_exercice.aggregate([
  { $match: { requetes: { $gte: 1500 } } },
  { $group: {
      _id: null,
      jours:   { $sum: 1 },
      total:   { $sum: "$requetes" },
      minimum: { $min: "$requetes" },
      maximum: { $max: "$requetes" }
  } },
  { $project: { _id: 0 } }
])
```

`$match` **réduit les documents avant** le regroupement. Les jours retenus sont
03, 04 et 06, donc :

- **3 jours** ;
- total = 1900 + 2200 + 1750 = **5 850** ;
- minimum **1 750**, maximum **2 200**.

> **Erreur fréquente :** si tu obtiens encore 6 jours et 8 600, c'est que le
> `$match` n'a pas été appliqué (ou que le résultat de la question 8.1 a été
> recopié). Avec le filtre `requetes >= 1500`, les jours 02 (750), 05 (950) et
> 01 (1050) sont exclus.

Mettre `$match` en premier est toujours préférable : moins de documents à
regrouper, donc moins de travail.

Autres étapes utiles : `$sort`, `$limit`, `$count`, `$lookup` (jointure),
`$unwind` (éclater un tableau), `$addFields`, `$out` (écrire le résultat).

---

## 9. La chaîne complète TP02 → TP04

L'exercice 9 du TP04 relie tout le parcours :

```bash
hdfs dfs -ls "/user/$USER/tp_nasa"
read -r -p "Chemin HDFS du dossier par_jour : " SORTIE
hdfs dfs -ls "$SORTIE"

hdfs dfs -getmerge "$SORTIE/part-*" trafic_hdfs.tsv
LC_ALL=C python3 tsv_vers_json.py trafic_hdfs.tsv trafic_hdfs.jsonl

mongoimport --uri mongodb://127.0.0.1:27017/ismagi_tp04 \
  --collection trafic_tp02 --file trafic_hdfs.jsonl \
  --mode upsert --stopOnError
```

- `getmerge` **concatène** tous les `part-*` en un seul fichier local. Sans
  lui, il faudrait importer chaque partie séparément.
- Python convertit les dates NASA en ISO et produit un document par jour.
- `mongoimport` charge la collection `trafic_tp02`, séparée de la collection
  d'exercice : les données réelles ne polluent pas les données de test.

Chiffres obtenus :

| Mesure | Valeur |
|---|---|
| Lignes lues par le Mapper | 1 891 715 |
| Paires émises | 1 891 714 |
| Groupes Reduce (jours) | 28 |
| Total des requêtes | 1 891 714 |
| Minimum par jour | 27 121 |
| Maximum par jour | 134 203 |

L'agrégation MongoDB sur `trafic_tp02` retrouve **les mêmes** 28 jours et le
même total que Python : la donnée n'a pas été altérée par la conversion. C'est
une **validation croisée** de toute la chaîne.

Pourquoi 1 891 714 et non 1 891 715 ? Une ligne n'a pas produit de paire
(ligne vide ou non conforme au motif). La somme des compteurs par jour est donc
égale au nombre de paires émises, pas au nombre de lignes lues.

---

## 10. Synthèse : qui fait quoi, et pourquoi

| Étape | Outil | Entrée | Sortie |
|---|---|---|---|
| Télécharger | `wget` | URL | `.gz` local |
| Décompresser | `gunzip` | `.gz` | `.log` local |
| Stocker | **HDFS** | fichier local | blocs répliqués |
| Compter | **MapReduce / Streaming** | journal HDFS | `part-r-*` (TSV) |
| Ordonnancer | **YARN** | job | conteneurs, états |
| Récupérer | `getmerge` | `part-*` | TSV local |
| Convertir | **Python** | TSV | JSONL typé |
| Charger | `mongoimport` | JSONL | collection MongoDB |
| Interroger | **MongoDB** | documents | résultats, agrégats |

Les idées à retenir :

1. **HDFS stocke, MapReduce calcule, YARN orchestre.** Ne pas confondre.
2. Un fichier HDFS est découpé en **blocs** ; la réplication est **par bloc**.
3. Un **bloc** n'est pas une **réplique** : 3 blocs sur un DataNode = 1 copie
   de chaque bloc.
4. Le **facteur demandé** n'est pas toujours le **facteur réel** (un seul nœud).
5. MapReduce raisonne en **clé → valeur** ; le **shuffle** regroupe les clés.
6. Le Reducer exige une entrée **triée** : d'où `sort` en local et le shuffle
   dans Hadoop.
7. Hadoop **refuse d'écraser** un dossier de sortie : supprimer ou changer de
   nom.
8. Un **index** réduit les documents examinés, mais coûte en écriture et en
   espace.
9. Le modèle **document** est flexible, mais les **types** comptent.
10. Une chaîne Big Data se **vérifie** : sommes, compteurs, comparaison
    Hadoop/Python/MongoDB.

---

## 11. Mémo des commandes

### HDFS / Hadoop

```bash
jps
start-dfs.sh && start-yarn.sh
hdfs dfsadmin -report
yarn node -list

hdfs dfs -mkdir -p /user/$USER/tp_nasa/input
hdfs dfs -put NASA_access_log_Jul95 /user/$USER/tp_nasa/input/
hdfs dfs -ls -h /user/$USER/tp_nasa/input
hdfs dfs -stat '%n | %b | %o | %r' /user/$USER/tp_nasa/input/NASA_access_log_Jul95
hdfs fsck /user/$USER/tp_nasa/input/NASA_access_log_Jul95 -files -blocks -locations

hdfs dfs -rm -r -f /user/$USER/tp_nasa/output_wordcount
hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar \
  wordcount /user/$USER/tp_nasa/input /user/$USER/tp_nasa/output_wordcount

hdfs dfs -cat /user/$USER/tp_nasa/output_wordcount/part-r-* | sort -k2 -nr | head
hdfs dfs -get /user/$USER/tp_nasa/output_wordcount/part-r-00000 resultat.txt
hdfs dfs -getmerge "$SORTIE/part-*" trafic_hdfs.tsv
```

### Hadoop Streaming

```bash
python3 mapper.py < echantillon.log | LC_ALL=C sort | python3 reducer_somme.py

hadoop jar "$STREAMING_JAR" \
  -files mapper.py,reducer_somme.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer_somme.py" \
  -input "$ENTREE" -output "$BASE/sortie"
```

### YARN

```bash
yarn application -list
yarn application -list -appStates ALL
yarn logs -applicationId application_...
```

### MongoDB

```bash
python3 tsv_vers_json.py trafic.tsv trafic.jsonl
mongoimport --uri mongodb://127.0.0.1:27017/ismagi_tp04 \
  --collection trafic_exercice --file trafic.jsonl \
  --mode upsert --stopOnError
mongosh "mongodb://127.0.0.1:27017/ismagi_tp04"
```

```javascript
db.trafic_exercice.countDocuments({})
db.trafic_exercice.find({ requetes: { $gte: 1500 } },
  { _id: 0, jour: 1, requetes: 1 }).sort({ requetes: -1 }).limit(3)
db.trafic_exercice.createIndex({ jour: 1 })
db.trafic_exercice.find({ jour: "1995-07-04" }).explain("executionStats")
db.trafic_exercice.aggregate([
  { $group: { _id: null, jours: { $sum: 1 }, total: { $sum: "$requetes" } } }
])
```

---

## 12. Glossaire

| Terme | Définition |
|---|---|
| **Bloc** | plus petite unité de stockage HDFS (128 Mio par défaut) |
| **BSON** | format binaire de MongoDB, extension de JSON |
| **Collection** | ensemble de documents MongoDB (≈ table SQL) |
| **Compteur** | statistique produite par un job MapReduce |
| **DataNode** | serveur qui stocke les blocs |
| **Document** | objet JSON/BSON dans une collection |
| **HDFS** | système de fichiers distribué de Hadoop |
| **Idempotent** | rejouable sans changer le résultat (ex. `upsert`) |
| **Index** | structure qui accélère la recherche d'un champ |
| **JSONL** | un objet JSON par ligne |
| **Map** | phase qui transforme chaque enregistrement en paires clé/valeur |
| **NameNode** | serveur qui garde les métadonnées HDFS |
| **NoSQL** | familles de bases non relationnelles (document, clé-valeur, colonne, graphe) |
| **Partitioner** | fonction qui dirige les clés vers les Reducers |
| **Pipeline** | suite d'étapes d'agrégation MongoDB |
| **Projection** | choix des champs affichés par `find` |
| **Réplication** | nombre de copies d'un bloc |
| **Reduce** | phase qui agrège les valeurs d'une même clé |
| **Shuffle** | tri et transfert des sorties Map vers les Reduce |
| **Streaming** | exécution de Mapper/Reducer externes (Python, etc.) |
| **TSV** | valeurs séparées par des tabulations |
| **YARN** | gestionnaire de ressources de Hadoop |

---

## 13. Questions de révision (avec réponses courtes)

**1. Différence entre le fichier local et le fichier HDFS ?**
Le local est sur le disque d'Ubuntu ; le HDFS est découpé en blocs répliqués
sur les DataNodes. `hdfs dfs -put` copie l'un vers l'autre, sans supprimer la
source.

**2. Qui conserve les métadonnées ? Qui conserve les blocs ?**
Le NameNode pour les métadonnées ; les DataNodes pour les blocs.

**3. Pourquoi HDFS découpe-t-il en blocs ?**
Pour répartir, répliquer, traiter en parallèle et dépasser la taille d'un
disque.

**4. Le SecondaryNameNode est-il un secours ?**
Non : il fait des checkpoints du journal du NameNode, il ne prend pas le
relais.

**5. Trois blocs sur un même DataNode = trois répliques ?**
Non : trois blocs différents avec une seule copie chacun.

**6. Rôle de YARN ?**
Attribuer les ressources (conteneurs), lancer et suivre les applications.

**7. Que produit le Mapper pour chaque token ?**
Une paire `(token, 1)`.

**8. Que fait le shuffle ?**
Il trie et regroupe les paires de même clé vers le même Reducer.

**9. Que calcule le Reducer ?**
La somme (ou l'agrégat) des valeurs d'une même clé.

**10. Pourquoi le dossier de sortie doit-il être absent ?**
Pour éviter d'écraser un résultat existant ; Hadoop refuse par sécurité.

**11. Différence `-put` / `-get` ?**
`-put` : local → HDFS. `-get` : HDFS → local.

**12. Pourquoi WordCount ne suffit-il pas pour les codes HTTP ?**
Il découpe sur les espaces et ne comprend pas les colonnes ; il confond
guillemets, URL, tailles et codes.

**13. Pourquoi tester le Mapper localement ?**
Pour vérifier le motif sur un petit extrait avant de lancer un job coûteux.

**14. Pourquoi `LC_ALL=C` ?**
Pour un tri octet par octet identique à Hadoop et la reconnaissance des mois
anglais.

**15. Pourquoi le Reducer a-t-il besoin d'une entrée triée ?**
Pour traiter les clés contiguës et n'avoir qu'un seul total en mémoire.

**16. Différence entre `matchedCount` et `modifiedCount` ?**
Le premier compte les documents trouvés ; le second ceux réellement modifiés.

**17. Pourquoi `_id` = date ?**
Pour garantir l'unicité et rendre l'import rejouable sans doublon.

**18. Pourquoi un index accélère-t-il `find({jour: ...})` ?**
Il évite le parcours complet : 6 documents examinés deviennent 1.

**19. Que fait `$group` avec `_id: null` ?**
Il réunit tous les documents en un seul groupe pour calculer des agrégats
globaux.

**20. Pourquoi `$match` avant `$group` ?**
Pour réduire le nombre de documents avant l'agrégation.

**21. Pourquoi 1 891 714 paires pour 1 891 715 lignes ?**
Une ligne n'a pas produit de paire (vide ou non conforme au motif).

**22. Pourquoi la somme par jour égale-t-elle la somme par heure ?**
Les deux Mappers retiennent les mêmes lignes ; seule la clé change.

**23. Un fichier de 10 Mio avec des blocs de 4 Mio fait-il 3 blocs ?**
Oui : 4 + 4 + 2 Mio.

**24. Demander une réplication 2 sur un seul DataNode donne-t-il 2 copies ?**
Non : la cible est 2, la réalité est 1. `fsck` le montre.

**25. Pourquoi Hadoop puis MongoDB ?**
Hadoop pour le calcul batch massif ; MongoDB pour l'interrogation interactive
du résultat.

---

## 14. Ce qu'il faut absolument retenir

- **HDFS = stockage**, **MapReduce = calcul**, **YARN = ressources**.
- Un fichier HDFS est une suite de **blocs** ; la **réplication** est par bloc.
- MapReduce transforme tout en **clé → valeur**, puis regroupe par clé.
- Le **shuffle** est le pont entre Map et Reduce ; il trie et rapproche les
  clés.
- **Hadoop Streaming** permet d'écrire Map/Reduce en Python avec un contrat
  simple : stdin → `clé<TAB>valeur` → stdout.
- Toujours **tester localement** un Mapper sur un extrait avant le cluster.
- **MongoDB** stocke des **documents** ; `_id` est unique et indexé.
- Un **index** réduit les documents examinés ; il faut le justifier par
  `explain`.
- Le **pipeline d'agrégation** enchaîne `$match`, `$group`, `$project`…
- Une chaîne Big Data se **valide par les chiffres** : compteurs, sommes,
  comparaison des outils.

---

*Cours rédigé à partir des énoncés TP01–TP04 (Pr AISSA Mohamed Khalil,
ISMAGI, 2026–2027), des scripts du projet et des réponses du TP04.*
