# 01 — Introduction : le fil rouge

> [Sommaire](../README.md) · [Suivant →](02-big-data-environnement.md)

Les quatre TP racontent **une seule histoire** : analyser les journaux HTTP du
serveur web du Kennedy Space Center de la NASA (juillet 1995), d'abord avec
Hadoop, puis avec MongoDB.

[![Pipeline Hadoop : archive NASA, fichier local Ubuntu, entrée HDFS, job MapReduce orchestré par YARN, sortie HDFS, import MongoDB et requêtes](../schemas/pipeline-hadoop.png)](../schemas/pipeline-hadoop.svg)

*Figure 1 — Le pipeline complet des TP. En vert, le chemin principal des données ; en violet, le stockage ; les flèches grises sont les transferts. Les commandes exactes sont indiquées sous chaque étape. Cliquer sur l'image pour ouvrir la version vectorielle.*

Les trois briques et leur rôle, à retenir dès maintenant :

| Brique | Rôle | Ne fait **pas** |
|---|---|---|
| **HDFS** | stocker les fichiers en blocs répartis | calculer |
| **MapReduce** | calculer en parallèle (Map puis Reduce) | stocker durablement |
| **YARN** | attribuer les ressources et suivre les jobs | calculer ni stocker |
| **MongoDB** | stocker des documents et répondre à des requêtes interactives | faire du calcul batch massif |

## Hadoop en un coup d'œil

Hadoop n'est pas un seul programme : c'est une **suite de modules** qui se
répartissent le travail.

| Module | Rôle | Où le voir dans le cours |
|---|---|---|
| **Hadoop Common** | bibliothèques communes, configuration, RPC, système de fichiers abstrait | chapitres 02 et 04 |
| **HDFS** | stockage distribué en blocs répliqués | chapitres 03 et 04 |
| **YARN** | gestion des ressources et des conteneurs | chapitre 07 |
| **MapReduce** | modèle de calcul Map → Shuffle → Reduce | chapitres 05 et 06 |

Autour de ce noyau gravitent des projets de l'écosystème : **Hive** (SQL sur
Hadoop), **HBase** (base colonne), **Spark** (calcul en mémoire), **ZooKeeper**
(coordination), **Sqoop** (import/export relationnel), **Flume** (collecte de
journaux), **Oozie** (workflows) ou **Tez** (DAG). Les TP se concentrent sur le
noyau : HDFS, YARN et MapReduce, puis MongoDB pour la restitution.

> **Phrase clé du TP01 :** « HDFS n'a pas compté les mots : il a stocké les
> données et le résultat. MapReduce a réalisé le comptage. YARN a géré
> l'exécution et les ressources. »

---

> [Sommaire](../README.md) · [Suivant →](02-big-data-environnement.md)
