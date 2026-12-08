# 10 — La chaîne complète TP02 → TP04

> [← Précédent](09-mongodb.md) · [Sommaire](../README.md) · [Suivant →](11-synthese-memo.md)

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

> [← Précédent](09-mongodb.md) · [Sommaire](../README.md) · [Suivant →](11-synthese-memo.md)
