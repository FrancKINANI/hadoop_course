# 12 — Glossaire

> [← Précédent](11-synthese-memo.md) · [Sommaire](../README.md) · [Suivant →](13-questions-revision.md)

| Terme | Définition |
|---|---|
| **ApplicationMaster (AM)** | processus YARN qui pilote une application : négocie les conteneurs et suit les tâches |
| **Bloc** | plus petite unité de stockage HDFS (128 Mio par défaut) |
| **Block report** | liste des blocs stockés qu'un DataNode envoie au NameNode |
| **BSON** | format binaire de MongoDB, extension de JSON |
| **Checksum** | empreinte de vérification attachée à un bloc ou à un paquet |
| **Collection** | ensemble de documents MongoDB (≈ table SQL) |
| **Combiner** | mini-Reducer exécuté côté Map pour agréger avant le shuffle |
| **Compteur** | statistique produite par un job MapReduce |
| **Conteneur (YARN)** | allocation de mémoire et de vCPU sur un nœud pour exécuter un processus |
| **DataNode** | serveur qui stocke les blocs et leurs checksums |
| **Document** | objet JSON/BSON dans une collection |
| **Edits** | journal des modifications du namespace du NameNode |
| **Fédération** | plusieurs NameNodes indépendants, chacun avec son namespace |
| **fsimage** | instantané complet du namespace du NameNode |
| **HDFS** | système de fichiers distribué de Hadoop |
| **Heartbeat** | signal périodique envoyé par un DataNode ou un NodeManager |
| **Idempotent** | rejouable sans changer le résultat (ex. `upsert`) |
| **Index** | structure qui accélère la recherche d'un champ |
| **InputFormat** | classe qui découpe l'entrée et fournit un `RecordReader` |
| **JournalNode** | nœud qui partage le journal `edits` en configuration HA |
| **JSONL** | un objet JSON par ligne |
| **Map** | phase qui transforme chaque enregistrement en paires clé/valeur |
| **NameNode** | serveur qui garde le namespace et la carte des blocs |
| **NodeManager (NM)** | agent YARN d'un nœud : lance et surveille les conteneurs |
| **NoSQL** | familles de bases non relationnelles (document, clé-valeur, colonne, graphe) |
| **Partitioner** | fonction qui dirige les clés vers les Reducers |
| **Pipeline** | suite d'étapes d'agrégation MongoDB ; ou chaîne d'écriture HDFS |
| **Projection** | choix des champs affichés par `find` |
| **Rack-aware** | placement des répliques sur des racks différents |
| **RecordReader** | composant qui transforme les octets d'un split en enregistrements |
| **Reduce** | phase qui agrège les valeurs d'une même clé |
| **Réplication** | nombre de copies d'un bloc |
| **ResourceManager (RM)** | maître YARN qui arbitre les ressources du cluster |
| **Safe mode** | état de lecture seule du NameNode au démarrage |
| **Scheduler** | composant YARN qui attribue les conteneurs (FIFO, Capacity, Fair) |
| **SecondaryNameNode** | nœud de checkpoint qui fusionne `fsimage` et `edits` (pas un standby) |
| **Shuffle** | tri et transfert des sorties Map vers les Reduce |
| **Spill** | écriture temporaire sur disque du buffer de tri côté Map |
| **Split** | tranche logique de l'entrée confiée à un Mapper |
| **Streaming** | exécution de Mapper/Reducer externes (Python, etc.) |
| **TSV** | valeurs séparées par des tabulations |
| **YARN** | gestionnaire de ressources de Hadoop |
| **ZKFC** | contrôleur de basculement du NameNode en configuration HA |

---

> [← Précédent](11-synthese-memo.md) · [Sommaire](../README.md) · [Suivant →](13-questions-revision.md)
