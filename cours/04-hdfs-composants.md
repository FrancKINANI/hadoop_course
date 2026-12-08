# 04 — HDFS : composants internes

> [← Précédent](03-hdfs.md) · [Sommaire](../README.md) · [Suivant →](05-mapreduce.md)

Le chapitre 03 montre HDFS du point de vue de l'utilisateur : `put`, `ls`,
`fsck`, blocs et réplication. Ce chapitre ouvre le capot et détaille **ce que
font réellement le NameNode, les DataNodes et le SecondaryNameNode**, comment
les blocs sont placés, lus et réparés, et quelles sont les limites du système.

---

## 1. Le NameNode en détail

Le NameNode est le **maître** de HDFS. Il ne stocke aucune donnée utilisateur :
il tient l'**espace de noms** (l'arborescence) et la **carte des blocs**.

### 1.1 Le namespace

Le namespace contient :

- les répertoires et les fichiers ;
- les permissions, propriétaires et dates ;
- pour chaque fichier, la liste ordonnée de ses blocs et leur **generation
  stamp** (un numéro de version interne) ;
- les paramètres du fichier : taille, facteur de réplication, taille de bloc.

Chaque fichier, répertoire ou bloc est un **inode** en mémoire. C'est pour cela
que la mémoire du NameNode est la ressource critique d'un cluster HDFS.

### 1.2 fsimage et edits

Le NameNode persiste son état avec deux fichiers :

| Fichier | Contenu |
|---|---|
| **fsimage** | instantané complet du namespace à un moment donné |
| **edits** | journal des modifications depuis le dernier instantané |

Une écriture client (création, renommage, ajout d'un bloc) est d'abord écrite
dans le journal `edits`, puis appliquée en mémoire. Au démarrage, le NameNode :

1. charge la dernière `fsimage` ;
2. rejoue les `edits` pour reconstruire l'état courant ;
3. entre en **safe mode** ;
4. attend les rapports des DataNodes ;
5. sort du safe mode quand assez de blocs sont connus.

Les emplacements des blocs ne sont **pas** dans la `fsimage` : ils sont
reconstruits à partir des **block reports** des DataNodes. La `fsimage` dit
« ce fichier possède ces blocs » ; le BlockManager dit « ce bloc est sur A, B
et C ».

### 1.3 Le safe mode

Au démarrage, le NameNode ne connaît pas encore les DataNodes. Il reste en
**safe mode** (lecture seule) tant que le pourcentage de blocs rapportés est
inférieur au seuil de sécurité (`dfs.namenode.safemode.threshold-pct`, 0,999
par défaut, soit 99,9 %). Ensuite il sort automatiquement, ou manuellement :

```bash
hdfs dfsadmin -safemode get
hdfs dfsadmin -safemode enter
hdfs dfsadmin -safemode leave
```

### 1.4 Heartbeats et rapports de blocs

Les DataNodes envoient régulièrement des signaux au NameNode :

| Signal | Fréquence indicative | Rôle |
|---|---|---|
| **heartbeat** | toutes les 3 s | « je suis vivant » |
| **block report** | toutes les 6 h | liste complète des blocs stockés |
| **incremental block report** | après ajout/suppression | mise à jour ciblée |

Un DataNode sans heartbeat est d'abord **stale** (environ 30 s), puis
**dead** après environ 10 min 30 s (`2 × recheck-interval + 10 × heartbeat`).
Le NameNode recrée alors les copies manquantes sur d'autres nœuds.

### 1.5 Mémoire et limites

Le NameNode garde tout le namespace en mémoire. Ordre de grandeur : environ
**150 octets par fichier, par bloc et par répertoire**. Un million de petits
fichiers peut donc peser plusieurs centaines de mégaoctets, rien que pour les
métadonnées. C'est la raison pour laquelle HDFS préfère **peu de gros
fichiers** à beaucoup de petits.

---

## 2. Le DataNode en détail

Le DataNode est l'**esclave** de stockage : il garde les blocs sur ses disques
et les sert aux clients.

### 2.1 Stockage physique

Un DataNode stocke ses blocs dans un ou plusieurs répertoires déclarés par
`dfs.datanode.data.dir`. Chaque bloc est un fichier local :

```
blk_1073741825
blk_1073741825_1001.meta
```

Le fichier `.meta` contient les **checksums** et les métadonnées du bloc. Les
checksums permettent de détecter une corruption disque ou réseau.

### 2.2 Heartbeats et rapports

Le DataNode :

- envoie un heartbeat au NameNode pour signaler sa présence ;
- envoie un **block report** complet au démarrage et périodiquement ;
- envoie des **incremental block reports** quand un bloc est ajouté ou
  supprimé ;
- reçoit du NameNode les ordres de réplication, de suppression et de
  décommissionnement.

### 2.3 Vérification et panne disque

Chaque DataNode vérifie périodiquement l'intégrité de ses blocs (block
scanner). Si un checksum ne correspond plus :

1. le bloc est marqué **corrompu** ;
2. le DataNode le signale au NameNode ;
3. le NameNode supprime la copie corrompue et recrée une copie saine depuis
   une autre réplique.

Si un disque entier tombe, le DataNode continue avec ses autres volumes ; le
NameNode re-réplique les blocs perdus.

### 2.4 Décommissionner un nœud

Pour retirer proprement un DataNode (maintenance, remplacement) :

```bash
# Ajouter le nœud dans la liste d'exclusion, puis recharger
hdfs dfsadmin -refreshNodes
```

Le nœud passe en **decommissioning** : il copie ses blocs vers d'autres nœuds
avant de passer **decommissioned**. On ne débranche pas un DataNode brutalement
si on peut l'éviter.

---

## 3. Le SecondaryNameNode

### 3.1 Un checkpoint, pas un secours

Le SecondaryNameNode **n'est pas** un NameNode passif prêt à prendre le
relais. C'est un **checkpoint node** :

1. il télécharge `fsimage` et `edits` depuis le NameNode ;
2. il fusionne les deux en une nouvelle `fsimage` ;
3. il renvoie cette image au NameNode, qui peut repartir d'une base propre.

Cela évite que le journal `edits` ne grossisse indéfiniment et raccourcit le
temps de redémarrage du NameNode.

### 3.2 Ce qu'il ne fait pas

- Il ne sert pas les requêtes clients.
- Il ne remplace pas le NameNode en cas de panne.
- Il ne stocke pas les blocs.

La vraie haute disponibilité du NameNode est assurée par une configuration
**HA** (voir section 6), pas par le SecondaryNameNode.

---

## 4. Blocs, réplication et placement

### 4.1 Taille de bloc

La taille de bloc est fixée par `dfs.blocksize` (128 Mio par défaut dans
Hadoop 3, 64 Mio dans les anciennes versions). Elle est **logique** : le fichier
est découpé en tranches de cette taille, la dernière étant plus petite.

Attention : un **bloc HDFS** n'est pas un **split MapReduce**. Le split est une
découpe logique de l'entrée pour un Mapper ; il coïncide souvent avec le bloc,
mais ce sont deux notions différentes.

### 4.2 Politique de placement

Avec une réplication de 3, la politique classique **rack-aware** place :

1. la première copie sur le nœud qui écrit (si le client est un DataNode),
   sinon sur un nœud aléatoire ;
2. la deuxième sur un **autre rack** ;
3. la troisième sur le **même rack que la deuxième**, sur un autre nœud ;
4. les copies suivantes réparties, avec au plus une copie par nœud.

Objectif : survivre à la panne d'un nœud **et** à la panne d'un rack, sans
saturer le réseau entre racks.

### 4.3 Le pipeline de réplication

À l'écriture, le client n'envoie pas une copie à chaque DataNode. Il construit
un **pipeline** :

```
Client → DataNode 1 → DataNode 2 → DataNode 3
         ← ACK       ← ACK       ← ACK
```

Le client envoie des paquets (64 Kio par défaut), chaque DataNode écrit le
paquet puis le transmet au suivant. Les accusés de réception remontent le
pipeline en sens inverse. Si un DataNode échoue, le client ferme le pipeline,
retire le nœud fautif et continue avec les autres ; le NameNode recrée ensuite
les copies manquantes.

### 4.4 Sous-réplication et balancer

- **Sous-réplication** : un bloc a moins de copies que le facteur demandé. Le
  NameNode planifie des copies supplémentaires.
- **Sur-réplication** : trop de copies ; le NameNode en supprime.
- **Balancer** : rééquilibre les blocs entre les DataNodes quand un disque ou
  un nœud est plus rempli que les autres.

```bash
hdfs balancer -threshold 5
```

Le seuil indique l'écart de remplissage toléré, en pourcentage.

---

## 5. Lecture et écriture en détail

### 5.1 Écriture

1. Le client demande au NameNode de créer le fichier.
2. Le NameNode crée l'inode et choisit les DataNodes du premier bloc.
3. Le client ouvre un pipeline vers ces DataNodes.
4. Les paquets sont écrits, checksumés et acquittés.
5. Quand un bloc est plein, le client demande un nouveau bloc au NameNode.
6. À la fermeture, le NameNode enregistre la liste finale des blocs.

### 5.2 Lecture

1. Le client demande au NameNode les emplacements des blocs du fichier.
2. Le NameNode renvoie les DataNodes, triés par proximité réseau.
3. Le client lit chaque bloc auprès du DataNode le plus proche.
4. Il vérifie les checksums.
5. En cas d'erreur, il essaie une autre réplique et signale le bloc corrompu.

C'est la **localité de données** : le calcul peut être envoyé sur le nœud qui
possède déjà le bloc, plutôt que de déplacer les données.

### 5.3 Checksums et récupération

Chaque paquet écrit est accompagné d'un checksum. À la lecture, le client
recalcule le checksum et le compare à celui stocké dans le fichier `.meta`.
Une corruption est donc détectée côté client ou côté DataNode. HDFS préfère
**relire une autre copie** plutôt que de renvoyer des données douteuses.

---

## 6. Haute disponibilité et fédération

### 6.1 NameNode HA

Un NameNode unique est un **point de défaillance** : s'il tombe, HDFS devient
inaccessible. La configuration HA utilise :

- deux NameNodes : **Active** et **Standby** ;
- un ensemble de **JournalNodes** (Quorum Journal Manager) qui partagent le
  journal `edits` ;
- un **ZKFC** (ZooKeeper Failover Controller) qui surveille le NameNode actif
  et déclenche le basculement ;
- un mécanisme de **fencing** pour empêcher l'ancien actif de continuer à
  écrire.

Le Standby rejoue en continu les `edits` et peut prendre le relais rapidement.
En mode HA, c'est le Standby qui effectue les checkpoints, pas le
SecondaryNameNode.

### 6.2 Fédération

La **fédération** permet d'avoir plusieurs NameNodes, chacun gérant un
**namespace** distinct. Chaque namespace possède son propre arbre de fichiers
et son **block pool**. Un client peut monter les namespaces avec **ViewFs**,
qui joue le rôle de table de montage.

Cela permet de dépasser la limite mémoire d'un seul NameNode et d'isoler les
applications, sans changer le modèle HDFS.

---

## 7. Les limites de HDFS

### 7.1 Le problème des petits fichiers

Chaque fichier, bloc et répertoire occupe de la mémoire dans le NameNode.
Beaucoup de petits fichiers :

- saturent la mémoire du NameNode ;
- multiplient les allers-retours RPC ;
- gaspillent de l'espace disque (un bloc de 128 Mio pour un fichier de 1 Kio).

Solutions classiques : **HAR** (Hadoop Archive), **SequenceFile**,
**CombineFileInputFormat**, ou stockage dans un conteneur (Avro, Parquet).

### 7.2 Écritures aléatoires

HDFS est optimisé pour les **écritures séquentielles** et les gros fichiers.
Il ne permet pas de réécrire un octet au milieu d'un bloc. On peut **ajouter**
(append) à un fichier, mais pas le modifier arbitrairement. Pour changer un
fichier, on le réécrit.

### 7.3 Latence

HDFS n'est pas un système de fichiers local : chaque opération passe par le
NameNode et le réseau. Pour des accès interactifs à faible latence, on utilise
plutôt une base de données ou un cache.

---

## 8. Configuration et démons

| Fichier | Rôle principal |
|---|---|
| `core-site.xml` | `fs.defaultFS`, paramètres communs |
| `hdfs-site.xml` | réplication, répertoires, taille de bloc, HA |
| `yarn-site.xml` | ResourceManager, NodeManager |
| `mapred-site.xml` | framework MapReduce, history server |
| `hadoop-env.sh` | variables d'environnement Java et Hadoop |
| `workers` | liste des nœuds du cluster |

| Démon | Rôle |
|---|---|
| `NameNode` | namespace et carte des blocs |
| `DataNode` | stockage des blocs |
| `SecondaryNameNode` | checkpoint (hors HA) |
| `JournalNode` | journal partagé en HA |
| `ZKFC` | surveillance et basculement en HA |

---

## 9. Commandes d'administration

| Commande | Rôle |
|---|---|
| `hdfs dfsadmin -report` | capacité, DataNodes, blocs |
| `hdfs dfsadmin -safemode get` | état du safe mode |
| `hdfs dfsadmin -saveNamespace` | force un checkpoint |
| `hdfs dfsadmin -refreshNodes` | recharge la liste des nœuds |
| `hdfs dfsadmin -setQuota` | quota d'espace ou de fichiers |
| `hdfs fsck /chemin -files -blocks -locations` | vérifie un fichier |
| `hdfs balancer -threshold 5` | rééquilibre les blocs |
| `hdfs haadmin -getServiceState nn1` | état actif/standby |
| `hdfs storagepolicies -listPolicies` | politiques de stockage |
| `hdfs cacheadmin -listDirectives` | cache HDFS |

---

## À retenir

- Le **NameNode** garde le namespace et la carte des blocs, pas les données.
- `fsimage` + `edits` reconstruisent l'état ; les emplacements viennent des
  **block reports**.
- Le **DataNode** stocke les blocs et leurs checksums, et signale sa santé.
- Le **SecondaryNameNode** fait des checkpoints, ce n'est **pas** un standby.
- La réplication est **par bloc**, avec un placement **rack-aware**.
- Le pipeline d'écriture et la lecture directe auprès des DataNodes sont les
  deux chemins à connaître.
- La **HA** et la **fédération** répondent à la panne du NameNode et à la
  limite mémoire.
- HDFS est fait pour les **gros fichiers** et les **écritures séquentielles**.

---

> [← Précédent](03-hdfs.md) · [Sommaire](../README.md) · [Suivant →](05-mapreduce.md)
