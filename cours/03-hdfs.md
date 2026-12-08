# 03 — HDFS : stockage distribué

> [← Précédent](02-big-data-environnement.md) · [Sommaire](../README.md) · [Suivant →](04-hdfs-composants.md)

## À quoi sert HDFS ?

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

## Architecture : les trois démons

| Composant | Rôle | Analogie |
|---|---|---|
| **NameNode** | garde les **métadonnées** : noms, chemins, permissions, liste des blocs, emplacements | le catalogue de la bibliothèque |
| **DataNode** | stocke les **blocs** réels | les rayonnages |
| **SecondaryNameNode** | fusionne périodiquement `fsimage` et `edits` (checkpoint) | un archiviste, **pas** un secours |
| **Client HDFS** | demande les métadonnées, lit/écrit les blocs | le lecteur |

[![Architecture HDFS : le client interroge le NameNode pour les métadonnées, puis lit les blocs directement sur les DataNodes ; trois DataNodes montrent deux copies de chaque bloc](../schemas/hdfs-architecture.png)](../schemas/hdfs-architecture.svg)

*Figure 2 — Architecture HDFS. Le NameNode ne transporte pas les données : il renvoie les emplacements des blocs, et le client lit ou écrit directement sur les DataNodes. Le schéma montre un exemple à trois DataNodes avec une réplication de 2 ; dans le TP, un seul DataNode est disponible, donc la réplication réelle vaut 1.*

Point souvent mal compris : le **SecondaryNameNode n'est pas un NameNode de
secours**. Il ne prend pas le relais en cas de panne ; il allège le NameNode en
compactant son journal. Une vraie haute disponibilité du NameNode demande une
configuration *HA* avec *Standby NameNode*, hors programme de ces TP.

Le NameNode ne transporte **jamais** les données : il indique seulement où
sont les blocs. Le client lit ensuite directement auprès des DataNodes.

## Les blocs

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

## La réplication

Chaque bloc est copié `dfs.replication` fois (valeur par défaut : 3). Cela
protège contre la panne d'un disque, d'un serveur ou d'un rack, et permet de
lire un autre exemplaire si une copie est inaccessible.

- **Sur un seul DataNode**, HDFS ne peut pas placer deux copies sur deux
  machines : le facteur **demandé** peut valoir 2, mais le facteur **réel** sera
  1. C'est la différence entre la cible (`hdfs dfs -stat %r`) et ce que
  `fsck` constate réellement.
- La **politique de rack** place les copies sur des racks différents quand
  c'est possible, pour survivre à la panne d'un rack entier.

## Écriture et lecture, étape par étape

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

## Les commandes HDFS à connaître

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

## Ce qui a été fait au TP01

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

## Le TP03 en détail : mesurer les blocs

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

## Le scénario de panne du TP03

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

[![Scénario de perte d'un DataNode : C tombe puis le rack 1 puis A et C ; les blocs 1 et 3 finissent perdus](../schemas/hdfs-panne.png)](../schemas/hdfs-panne.svg)

*Figure 3 — Les trois scénarios du TP03 (schéma de réflexion : aucun service n'est arrêté). En vert, un fichier encore lisible ; en rouge, la perte des blocs 1 et 3 quand A et C tombent. Les deux premières pannes laissent le fichier lisible avec une seule copie par bloc ; la troisième entraîne une perte de données.*

Sur la VM à un seul DataNode, demander `dfs.replication=2` ne crée pas deux
copies : `-stat` montre la **cible** 2, `fsck` montre la **réalité** 1. Un
facteur demandé n'est pas une garantie physique.

---

> [← Précédent](02-big-data-environnement.md) · [Sommaire](../README.md) · [Suivant →](04-hdfs-composants.md)
