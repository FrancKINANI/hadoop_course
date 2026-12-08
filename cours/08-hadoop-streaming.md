# 08 — Hadoop Streaming

> [← Précédent](07-yarn.md) · [Sommaire](../README.md) · [Suivant →](09-mongodb.md)

## Le principe

Hadoop Streaming permet d'utiliser **n'importe quel exécutable** comme Mapper
ou Reducer, à condition de respecter un contrat simple :

```
Mapper :  lit des lignes sur stdin  →  écrit "clé<TAB>valeur" sur stdout
Reducer : lit des lignes triées par clé sur stdin  →  écrit le résultat
```

Hadoop fournit le tri et le regroupement ; le programme n'a pas à gérer la
distribution, les fichiers ni les pannes.

## Le contrat clé/valeur

- La **clé** et la **valeur** sont séparées par une **tabulation** (`\t`).
- Le Mapper peut émettre **plusieurs** paires par ligne, ou **aucune**.
- Le Reducer reçoit les clés **triées et contiguës**.
- Une valeur textuelle doit être convertie (`int`) pour être additionnée.

## Le Reducer générique du TP02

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

## Tester localement avant de lancer Hadoop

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

## Lancer le job complet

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

## Les cinq Mappers du TP02

### a) Codes HTTP — `mapper_codes.py`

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

### b) Requêtes par jour — `mapper_jour.py`

```python
motif = re.compile(
    r'\[([0-9]{2}/[A-Za-z]{3}/[0-9]{4}):'
    r'([01][0-9]|2[0-3]):'
)
```

- groupe 1 : `01/Jul/1995` (jour/mois/année) ;
- groupe 2 : l'heure `00` à `23` ;
- la clé émise est le **groupe 1**, la valeur `1`.

### c) Requêtes par heure — `mapper_heure.py`

Même motif, mais la clé est le **groupe 2** :

```python
cle = resultat.group(2)
```

`18` regroupe donc toutes les requêtes de **18:00 à 18:59**, tous les jours
confondus.

### d) URL les plus demandées — `mapper_url.py`

```python
motif = re.compile(r'"[A-Z]+\s+([^"\s]+)')
```

- `"` : début de la requête ;
- `[A-Z]+` : la méthode (`GET`, `POST`…) ;
- `\s+` : espaces ;
- `([^"\s]+)` : la cible jusqu'au prochain espace ou guillemet.

`/b` et `/b?mode=1` restent **deux clés distinctes** : le Mapper ne normalise
pas les paramètres.

### e) Volume par jour — `mapper_volume.py`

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

## Lire et interpréter les résultats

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

> [← Précédent](07-yarn.md) · [Sommaire](../README.md) · [Suivant →](09-mongodb.md)
