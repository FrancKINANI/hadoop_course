# 09 — MongoDB et NoSQL

> [← Précédent](08-hadoop-streaming.md) · [Sommaire](../README.md) · [Suivant →](10-chaine-complete.md)

## Pourquoi une base NoSQL après Hadoop ?

Hadoop est excellent pour le **batch** : traiter une fois 205 Mo et produire un
résultat. Mais un tableau de bord doit ensuite **filtrer, trier et interroger**
ce résultat en millisecondes. Relancer un job MapReduce pour chaque clic n'a
aucun sens. MongoDB apporte la couche **interactive** :

| Besoin | Outil |
|---|---|
| traiter tout le journal une fois | Hadoop MapReduce / Streaming |
| chercher le 4 juillet, trier les jours chargés, agréger | MongoDB |

## Le modèle documentaire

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

## JSON, JSONL et BSON

- **JSON** : texte, un objet.
- **JSONL** (JSON Lines) : **un objet JSON par ligne**, sans tableau
  englobant. C'est le format attendu par `mongoimport` pour un flux.
- **BSON** : représentation binaire utilisée en interne par MongoDB ; elle
  ajoute des types (dates, entiers 32/64 bits, ObjectId, binaire…).

Attention aux **types** : `1050` (nombre) et `"1050"` (chaîne) ne se comparent
pas de la même façon. Le script Python écrit bien un entier.

## Serveur, client et outils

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

## Préparer les données : TSV → JSONL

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

## Importer dans MongoDB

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

## CRUD : créer, lire, modifier, supprimer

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

## Filtrer, projeter, trier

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

## Les index et `explain`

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

## Le pipeline d'agrégation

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

> [← Précédent](08-hadoop-streaming.md) · [Sommaire](../README.md) · [Suivant →](10-chaine-complete.md)
