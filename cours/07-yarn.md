# 07 — YARN : l’orchestration

> [← Précédent](06-mapreduce-composants.md) · [Sommaire](../README.md) · [Suivant →](08-hadoop-streaming.md)

YARN (*Yet Another Resource Negotiator*) est le **gestionnaire de ressources**
de Hadoop. Il ne calcule pas : il décide **où** et **avec combien de
ressources** les applications vont tourner, puis surveille leur exécution.

---

## 1. Pourquoi YARN ?

Dans Hadoop 1, MapReduce faisait deux métiers à la fois :

- gérer les ressources du cluster (avec un `JobTracker` unique) ;
- exécuter les tâches Map et Reduce (avec des `TaskTracker`).

Cette architecture avait trois défauts :

1. le `JobTracker` était un **goulot d'étranglement** et un point de panne ;
2. les ressources étaient découpées en **slots fixes** (map/reduce), souvent
   mal utilisées ;
3. seul MapReduce pouvait tourner sur le cluster.

YARN sépare les deux responsabilités :

- **gestion des ressources** : ResourceManager, NodeManager ;
- **exécution d'une application** : ApplicationMaster et conteneurs.

Résultat : plusieurs frameworks (MapReduce, Spark, Flink, Tez) peuvent
partager le même cluster.

---

## 2. Les composants

| Composant | Rôle |
|---|---|
| **ResourceManager (RM)** | arbitre global des ressources du cluster |
| **NodeManager (NM)** | agent d'un nœud : lance et surveille les conteneurs |
| **ApplicationMaster (AM)** | un par application : négocie les conteneurs, suit les tâches |
| **Conteneur** | allocation de ressources (mémoire, vCPU) sur un nœud |

### 2.1 ResourceManager

Le RM est le maître du cluster. Il contient :

- **ApplicationManager** : reçoit les soumissions, lance l'AM, gère le cycle de
  vie des applications ;
- **Scheduler** : attribue les conteneurs selon la politique de files
  (FIFO, Capacity, Fair) ;
- **ResourceTrackerService** : enregistre les NodeManagers et reçoit leurs
  heartbeats.

Le RM ne suit pas l'exécution interne des tâches : c'est le rôle de l'AM.

### 2.2 NodeManager

Un NM tourne sur chaque nœud. Il :

- s'enregistre auprès du RM et lui envoie des heartbeats ;
- connaît les ressources du nœud (mémoire, vCPU, disques) ;
- lance, surveille et arrête les conteneurs ;
- nettoie les ressources locales et collecte les journaux.

### 2.3 ApplicationMaster

L'AM est lancé dans un conteneur dès qu'une application est acceptée. Pour un
job MapReduce, il :

1. reçoit les splits et la configuration ;
2. demande des conteneurs pour les Maps et les Reduces ;
3. lance les tâches sur les nœuds attribués ;
4. suit leur progression, relance les échecs ;
5. écrit l'état final et libère les ressources.

Un AM différent existe pour chaque framework (Spark, Flink…).

### 2.4 Conteneur

Un conteneur est une **unité d'allocation** : un ensemble de ressources
(mémoire, vCPU) réservé sur un nœud pour exécuter un processus. Ce n'est pas
une machine virtuelle ni un conteneur Docker : c'est une abstraction YARN.

---

## 3. Le modèle de ressources

YARN raisonne en **mémoire** et **vCPU** :

- `yarn.nodemanager.resource.memory-mb` : mémoire totale offerte par le NM ;
- `yarn.nodemanager.resource.cpu-vcores` : nombre de vCPU offerts ;
- `yarn.scheduler.maximum-allocation-mb` : taille maximale d'un conteneur ;
- `yarn.scheduler.minimum-allocation-mb` : granularité minimale.

Une demande de conteneur précise la mémoire, les vCPU et éventuellement un
label de nœud. Le scheduler cherche un nœud qui satisfait la demande.

Les ressources sont organisées en **files** (queues). Une file peut avoir une
capacité garantie, une capacité maximale et des priorités.

---

## 4. Cycle de vie d'une application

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

Si l'AM échoue, YARN relance une tentative d'application (par défaut 2). Si
une tâche échoue, c'est l'AM qui la relance.

---

## 5. Les schedulers

Le scheduler décide **quel conteneur** obtient **quelle ressource**. Trois
politiques classiques :

| Scheduler | Principe | Avantage | Limite |
|---|---|---|---|
| **FIFO** | une seule file, premier arrivé premier servi | simple | un gros job bloque les suivants |
| **Capacity** | files avec capacité garantie et élasticité | isolation, plusieurs organisations | configuration plus lourde |
| **Fair** | partage équitable, préemption possible | équilibre entre jobs | réglages de poids et de préemption |

En pratique, Capacity et Fair sont les plus utilisées. Le choix se fait dans
`yarn-site.xml` (`yarn.resourcemanager.scheduler.class`).

---

## 6. Suivre un job

```bash
jps                                   # démons Java en cours
yarn node -list                       # NodeManagers enregistrés
yarn application -list                # applications actives
yarn application -list -appStates ALL # actives + terminées
yarn application -status application_...  # état détaillé
yarn logs -applicationId application_...  # journaux
yarn queue -status default            # état d'une file
```

Interface web : **http://localhost:8088** (identifiant, nom, utilisateur,
état, progression, durée, ressources). L'identifiant
`application_<timestamp>_<num>` est affiché au lancement ; il permet de
retrouver le job partout.

---

## 7. Haute disponibilité

Le ResourceManager peut être un point de panne. La configuration **HA** utilise :

- deux ResourceManagers : **Active** et **Standby** ;
- ZooKeeper pour l'élection et le *leader election* ;
- un stockage partagé pour l'état des applications ;
- un mécanisme de basculement automatique.

En cas de panne de l'actif, le standby reprend les applications en cours. Les
NodeManagers se ré-enregistrent auprès du nouveau RM.

---

## 8. YARN et les autres frameworks

YARN ne connaît pas MapReduce. Il sait seulement lancer un **AM** et des
**conteneurs**. C'est pourquoi on peut exécuter sur le même cluster :

- **MapReduce** : AM MapReduce, tâches Map/Reduce ;
- **Spark** : AM Spark, exécuteurs Spark ;
- **Flink** : AM Flink, TaskManagers ;
- **Tez** : AM Tez, tâches DAG.

Chaque framework fournit son AM et ses conteneurs ; YARN fournit les ressources
et la supervision.

---

## 9. Dans les TP

Dans le TP01, YARN intervient dès que l'on lance :

```bash
hadoop jar $HADOOP_HOME/share/hadoop/mapreduce/hadoop-mapreduce-examples-*.jar \
  wordcount /user/$USER/tp_nasa/input /user/$USER/tp_nasa/output_wordcount
```

On peut suivre l'application :

```bash
yarn application -list -appStates ALL
```

et vérifier qu'elle termine en `FINISHED` / `SUCCEEDED`. Les compteurs du job
sont visibles dans l'interface du ResourceManager et dans la sortie du client.

---

## À retenir

- YARN **gère les ressources**, il ne calcule pas.
- **RM** arbitre, **NM** exécute localement, **AM** pilote une application,
  le **conteneur** est l'unité d'allocation.
- Un job MapReduce est une application YARN avec un AM et des conteneurs.
- Les **schedulers** (FIFO, Capacity, Fair) décident qui obtient quoi.
- YARN permet de partager un cluster entre MapReduce, Spark, Flink, etc.
- Les états `FINISHED` / `SUCCEEDED` sont les signes d'un job réussi.

---

> [← Précédent](06-mapreduce-composants.md) · [Sommaire](../README.md) · [Suivant →](08-hadoop-streaming.md)
