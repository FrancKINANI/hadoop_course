# 02 — Big Data et environnement

> [← Précédent](01-introduction.md) · [Sommaire](../README.md) · [Suivant →](03-hdfs.md)

## Les caractéristiques

Le Big Data désigne des données qu'un seul ordinateur ne peut plus traiter
confortablement avec les outils classiques. On résume souvent par des « V » :

- **Volume** : ici 205 Mo décompressés, près de **1,9 million de lignes** ;
  à l'échelle réelle, des téraoctets.
- **Vélocité** : les journaux arrivent en continu ; le traitement doit suivre.
- **Variété** : texte semi-structuré (journaux), TSV, JSON, données binaires.
- **Véracité** : lignes incomplètes, tailles `-`, codes d'erreur, doublons.
- **Valeur** : ce qui intéresse le métier (pages populaires, codes 404, pics
  de trafic) n'est pas visible directement dans le fichier brut.

## Pourquoi distribuer ?

Un seul serveur a trois limites : **stockage**, **mémoire** et **temps de
calcul**. La réponse du Big Data est le **passage à l'échelle horizontal** :
au lieu d'acheter une machine plus grosse (*scale up*), on ajoute plusieurs
machines ordinaires (*scale out*). Cela impose trois problèmes à résoudre :

1. **Où stocker ?** → un système de fichiers distribué : **HDFS**.
2. **Comment calculer ?** → un modèle de calcul parallèle : **MapReduce**.
3. **Qui distribue le travail ?** → un gestionnaire de ressources : **YARN**.

## Local vs distribué

Dans les TP, le cluster est **pseudo-distribué** : tous les démons tournent
dans **un seul conteneur**, mais ils communiquent comme sur un vrai cluster
(SSH local, ports réseau, blocs, réplication). C'est le meilleur compromis
pédagogique : les commandes et les concepts sont identiques, sans gérer
plusieurs machines.

---

Les TP ne tournent pas directement dans une VM Ubuntu avec `systemctl` : tout
est fourni par **deux conteneurs Docker** indépendants.

| Conteneur | Image | Contenu | Ports |
|---|---|---|---|
| `tp-hadoop` | `apache/hadoop:3.5.0` + config | HDFS, YARN, MapReduce, Python 3 | 9870, 9864, 8088, 8042 |
| `tp04-mongo` | `mongo:8.0` + Python 3 | `mongod`, `mongosh`, `mongoimport` | 27017 |

## Les commandes `make`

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

## Les différences avec un TP « VM »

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

## Interfaces web

| Service | URL |
|---|---|
| NameNode HDFS | http://localhost:9870 |
| ResourceManager YARN | http://localhost:8088 |
| DataNode | http://localhost:9864 |
| NodeManager | http://localhost:8042 |

Les liens affichés par Hadoop contiennent souvent le nom `hadoop` ; depuis le
navigateur de la machine hôte, il faut le remplacer par `localhost`.

---

> [← Précédent](01-introduction.md) · [Sommaire](../README.md) · [Suivant →](03-hdfs.md)
