# 19 — Orchestration, transformation et qualité

> [← Précédent](18-entrepots-cloud.md) · [Sommaire](../README.md) · [Suivant →](20-streaming.md)

Le chapitre 15 a écrit un job Spark. En production, un job ne vit jamais seul :
il dépend d'un dépôt de fichiers, alimente deux tables, doit tourner chaque
nuit, reprendre après une panne, et prévenir quelqu'un quand il échoue. Cette
partie — **l'ordonnancement, la transformation, le contrôle** — représente
l'essentiel du travail réel.

C'est aussi là que la leçon du TP02 se prolonge : un job qui ne se vérifie pas
ne vaut rien.

## Ce que fait un orchestrateur

| Fonction | Sans orchestrateur | Avec orchestrateur |
|---|---|---|
| Dépendances | un script en appelle un autre | un **DAG** déclare qui dépend de qui |
| Planification | `cron` | `schedule` dans le code, versionné |
| Reprise | on relance à la main | `retries`, `retry_delay` |
| Rejeu d'hier | on improvise | **backfill** d'une date |
| Suivi | `tail` des logs | interface web, historique, durées |
| Alertes | personne ne voit rien | notification sur échec/SLA |
| Parallélisme | séquentiel | tâches indépendantes en parallèle |

Le mot clé est **DAG** : graphe orienté acyclique. Pas de boucle, donc pas de
dépendance circulaire — et la possibilité de rejouer une branche isolée.

## Airflow

Le standard de fait. Trois composants :

| Composant | Rôle |
|---|---|
| **scheduler** | lit les DAG, décide ce qui doit tourner, met en file |
| **executor** | exécute (LocalExecutor, Celery, Kubernetes, `LocalKubernetes`) |
| **metadata DB** | historique des exécutions, états, logs |

Depuis Airflow 3, le **Task Execution API** sépare l'exécution des tâches du
scheduler (les workers peuvent tourner ailleurs), et les DAG sont **versionnés**.
Ce sont les deux limites historiques d'Airflow qui sautent.

Un DAG pour notre chaîne NASA, avec l'API moderne `@task` :

```python
from datetime import datetime

from airflow.decorators import task
from airflow.models import DAG

with DAG(
    dag_id="nasa_trafic",
    start_date=datetime(2026, 1, 1),
    schedule="0 3 * * *",      # tous les jours à 3 h
    catchup=False,              # ne pas rejouer tout le passé au déploiement
    default_args={"retries": 2, "retry_delay": 300},
    tags=["nasa", "silver"],
) as dag:

    @task
    def extraire(ds: str) -> str:
        """ds = date d'exécution (YYYY-MM-DD), fournie par Airflow."""
        return f"s3://bronze/nasa/{ds}/acces.log"

    @task
    def convertir(chemin: str) -> str:
        ...  # journal → Parquet typé ; renvoie le chemin du Parquet

    @task
    def agreger(chemin: str) -> str:
        ...  # requêtes par jour, par code ; renvoie la table gold

    @task
    def controler(table: str) -> None:
        ...  # vérifie les invariants, sinon lève une exception

    brut = extraire()
    argent = convertir(brut)
    or_ = agreger(argent)
    controler(or_)
```

Points à retenir sur le style :

- Les tâches **passent des chemins**, pas des DataFrames : chaque tâche est un
  processus indépendant, elle doit pouvoir tourner sur un autre nœud.
- Une tâche qui échoue est **relancée** ; elle doit donc être **idempotente**.
  Écrire dans `.../{ds}/` (partitionnée par date d'exécution) rend le rejeu
  inoffensif.
- `catchup=False` évite de lancer 2 000 exécutions le jour du déploiement.
- `controler` en dernière tâche rend l'échec **visible**, au lieu d'un tableau
  de bord silencieusement faux.

## Dagster et Prefect

| | Airflow | Dagster | Prefect |
|---|---|---|---|
| Modèle | tâches (operators) | **assets** (la donnée produite) | flux Python |
| Point fort | écosystème, adoption | lignage natif, typage, tests locaux | simplicité, code Python pur |
| Limite | orienté tâche, pas donnée | plus jeune, moins de connecteurs | gouvernance moins riche |

La différence de fond : Airflow raisonne en « étapes à exécuter », Dagster en
« tables à produire ». Pour un lakehouse, le modèle *asset* décrit mieux la
réalité — mais Airflow reste le plus répandu, et savoir le lire est
indispensable.

## dbt : la transformation en SQL versionné

**dbt n'orchestre pas** : il transforme. C'est un outil qui prend des modèles
SQL, les compile en `SELECT`, et les matérialise (vue, table, incrémental) dans
l'entrepôt. L'orchestrateur (Airflow, Dagster) lance `dbt run`.

Un modèle, avec incrémental et filigrane :

```sql
-- models/silver/trafic.sql
{{ config(
    materialized='incremental',
    unique_key=['jour', 'ressource'],
    partition_by={'field': 'jour', 'data_type': 'date'}
) }}

select
    to_date(jour, 'DD/MON/YYYY') as jour,
    heure,
    ressource,
    code,
    octets
from {{ ref('bronze_nasa_logs') }}
{% if is_incremental() %}
where to_date(jour, 'DD/MON/YYYY') > (select max(jour) from {{ this }})
{% endif %}
```

- `ref()` construit le **lignage** : dbt sait que `trafic` dépend de
  `bronze_nasa_logs`, et ordonne l'exécution.
- `materialized='incremental'` ne traite que le nouveau : c'est le
  `--mode upsert` du TP04, généralisé.
- `{{ this }}` désigne la table elle-même : le filigrane se lit dans la cible.
- `is_incremental()` est faux au premier passage (création complète), vrai
  ensuite — exactement ce qu'il faut pour un premier chargement.

Et les **tests**, qui sont la partie la plus sous-estimée :

```yaml
# models/silver/schema.yml
models:
  - name: trafic
    columns:
      - name: jour
        tests: [not_null]
      - name: code
        tests:
          - not_null
          - accepted_values:
              values: [200, 302, 304, 403, 404, 500]
    tests:
      - dbt_utils.expression_is_true:
          expression: "octets >= 0"
```

```bash
dbt run --select trafic+
dbt test --select trafic
dbt build            # run + test, dans l'ordre du lignage
```

Ces tests sont les **assertions du pipeline**. Un `unique` sur `jour` attrape
un doublon d'ingestion ; un `not_null` attrape une regex cassée ; un
`accepted_values` attrape un changement de format de journal. Ce sont les
« 1 891 714 » du TP02, mais exécutés automatiquement à chaque run.

## Idempotence : la propriété qui rend tout le reste possible

| Pattern | Comment | Risque |
|---|---|---|
| **remplacer la partition** | écrire dans `.../jour=1995-07-04/` en `overwrite` | aucun, si la partition est bien la bonne |
| **upsert** | `MERGE` sur une clé (`jour`, `ressource`) | doublons si la clé est mal choisie |
| **filigrane** | ne traiter que `date > max(date)` | trou si une date est sautée |
| **ajout pur** (`append`) | écrire sans écraser | doublons à chaque rejeu — à éviter |

Règle pratique : **une tâche doit produire le même résultat qu'elle soit
exécutée une ou dix fois.** C'est vrai d'un `MERGE`, d'un `overwrite` de
partition, d'un `upsert` MongoDB (`_id` = jour) ; c'est faux d'un `INSERT`
simple. Un pipeline dont les tâches sont idempotentes se répare en relançant ;
les autres se réparent à la main, à 3 h du matin.

## Qualité et observabilité

| Contrôle | Question posée | Outil typique |
|---|---|---|
| **schéma** | les colonnes et types sont-ils ceux attendus ? | contrats de données, dbt |
| **volume** | le nombre de lignes est-il plausible ? | test de fraîcheur/volume |
| **fraîcheur** | la table a-t-elle moins de 24 h ? | `dbt source freshness` |
| **unicité** | une ligne par clé ? | test `unique` |
| **domaine** | les codes sont-ils dans la liste ? | `accepted_values` |
| **lignage** | d'où vient cette valeur ? | Dagster, OpenLineage, catalogue |
| **anomalie** | la distribution a-t-elle changé ? | monitoring (Soda, Monte Carlo…) |

Le tableau de bord qui affiche un chiffre faux est pire qu'un tableau de bord
indisponible : il fait prendre des décisions. D'où la règle : **un pipeline
sans contrôle de qualité n'est pas terminé.**

## Les anti-patrons

| Anti-patron | Pourquoi c'est douloureux |
|---|---|
| `cron` + scripts chaînés par `&&` | aucune reprise, aucun parallélisme, invisible |
| un unique DAG monstre | un échec relance tout, 40 min perdues |
| tâches non idempotentes | un rejeu duplique les données |
| alertes sur tout | plus personne ne regarde |
| secrets en clair dans les DAG | fuite de credentials |
| pas de tests de données | erreurs silencieuses |
| tout en un seul job Spark de 6 h | impossible à reprendre au milieu |

## À retenir

1. Un **orchestrateur** apporte dépendances, reprises, backfill, alertes,
   historique : ce que `cron` ne sait pas faire.
2. **Airflow** = tâches en DAG (le plus répandu) ; **Dagster** = assets ;
   **Prefect** = Python.
3. **dbt** transforme en SQL versionné, avec `ref()`, matérialisations
   incrémentales et **tests** — ce n'est pas un orchestrateur.
4. **L'idempotence** est la propriété centrale : rejouer ne doit jamais
   dupliquer.
5. Les **tests de données** sont au pipeline ce que `assert` est au code.
6. Partitionner par date d'exécution (`{ds}`) rend les rejeux sans danger.
7. Un pipeline se termine par un **contrôle**, pas par une écriture.

---

> [← Précédent](18-entrepots-cloud.md) · [Sommaire](../README.md) · [Suivant →](20-streaming.md)
