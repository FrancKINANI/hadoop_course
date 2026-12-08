# 11 — Synthèse et mémo

> [← Précédent](10-chaine-complete.md) · [Sommaire](../README.md) · [Suivant →](12-glossaire.md)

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

## HDFS / Hadoop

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

## Hadoop Streaming

```bash
python3 mapper.py < echantillon.log | LC_ALL=C sort | python3 reducer_somme.py

hadoop jar "$STREAMING_JAR" \
  -files mapper.py,reducer_somme.py \
  -mapper "python3 mapper.py" \
  -reducer "python3 reducer_somme.py" \
  -input "$ENTREE" -output "$BASE/sortie"
```

## YARN

```bash
yarn application -list
yarn application -list -appStates ALL
yarn logs -applicationId application_...
```

## MongoDB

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

> [← Précédent](10-chaine-complete.md) · [Sommaire](../README.md) · [Suivant →](12-glossaire.md)
