# 21 — Architecture de production

> [← Précédent](20-streaming.md) · [Sommaire](../README.md) · [Suivant →](22-choisir-et-continuer.md)

Les chapitres 15 à 20 ont présenté les outils un par un. Une architecture
réelle les assemble, et surtout **ajoute ce qui n'est pas un outil** :
environnements, sécurité, gouvernance, coûts, procédures de reprise. C'est ce
qui sépare une démonstration d'un système.

## L'architecture de référence

```
┌────────────────────────────────────────────────────────────────────────────┐
│ RESTITUTION     BI (Metabase/Superset/Looker) · notebooks · API · exports  │
├────────────────────────────────────────────────────────────────────────────┤
│ GOLD            tables agrégées, larges et peu nombreuses                  │
├────────────────────────────────────────────────────────────────────────────┤
│ TRANSFORMATION  dbt / Spark + tests de données  ← orchestré (Airflow)      │
├────────────────────────────────────────────────────────────────────────────┤
│ SILVER          données typées, dédoublonnées, partitionnées               │
├────────────────────────────────────────────────────────────────────────────┤
│ BRONZE          copie brute, immuable, horodatée                           │
├────────────────────────────────────────────────────────────────────────────┤
│ INGESTION       batch (Airbyte) · flux (Kafka) · CDC (Debezium) · fichiers │
├────────────────────────────────────────────────────────────────────────────┤
│ STOCKAGE        S3/GCS/ADLS + Iceberg/Delta + catalogue                     │
├────────────────────────────────────────────────────────────────────────────┤
│ TRANSVERSE      IAM · secrets · lignage · monitoring · FinOps · RGPD        │
└────────────────────────────────────────────────────────────────────────────┘
```

Deux principes structurent cette pile :

1. **Une seule direction du flux.** Bronze ne dépend de rien, gold ne dépend
   que de silver. Aucune couche n'écrit vers l'amont : c'est ce qui permet de
   rejouer proprement.
2. **Chaque couche a un propriétaire et un contrat.** Un changement de schéma
   en bronze est une décision, pas un accident.

## Où ça tourne : trois modèles

| | Auto-hébergé (Kubernetes) | Managé (SaaS) | Sur site (on-prem) |
|---|---|---|---|
| Exemples | Spark opérateur, Trino, Airflow, MinIO | Databricks, BigQuery, Snowflake, EMR | cluster Hadoop historique |
| Coût fixe | serveurs + équipe | quasi nul | matériel + datacenter |
| Contrôle | total | limité | total |
| Effort | élevé | faible | très élevé |
| Souveraineté | selon hébergement | dépend du fournisseur | totale |

La tendance est nette : **managé par défaut, Kubernetes quand il y a une
raison** (souveraineté, coût à l'échelle, compétences internes, contraintes
réseau). Un cluster Hadoop sur site est aujourd'hui le choix de la
**continuité**, rarement celui du neuf.

## Gouvernance : les cinq sujets

| Sujet | Question | Mise en œuvre |
|---|---|---|
| **Catalogue** | où est la donnée, qui la possède ? | Unity, Glue, DataHub, OpenMetadata |
| **Lignage** | d'où vient ce chiffre ? | OpenLineage, dbt docs, Dagster |
| **Accès** | qui peut lire quoi ? | RBAC/ABAC, vues, *row-level security* |
| **Données personnelles** | y a-t-il des noms, IP, e-mails ? | classification, masquage, pseudonymisation, rétention |
| **Qualité** | la donnée est-elle fiable ? | tests, SLO, alerting (chapitre 19) |

Le point sensible sur notre jeu NASA : une **adresse IP est une donnée
personnelle** au sens du RGPD. Un vrai pipeline doit décider : la conserver
brute (bronze, accès restreint), la tronquer (`192.168.1.0`), ou la hacher
(pseudonyme stable pour compter des visiteurs uniques sans identifier). Le
choix se documente, il ne se devine pas.

## FinOps : trois coûts, pas un

| Coût | Ce qui le fait exploser | Levier |
|---|---|---|
| **stockage** | versions conservées, snapshots jamais expirés, doublons bronze | cycle de vie (IA/archive), `VACUUM`, compression |
| **calcul** | entrepôt qui tourne la nuit, requêtes non filtrées, jobs qui scannent tout | auto-suspend, partitionnement, cache, dimensionnement |
| **sortie réseau** (*egress*) | rapatrier des téraoctets hors du cloud | traiter sur place, compresser, éviter les copies entre régions |

Le pilotage utile n'est pas la facture mensuelle, c'est le **coût unitaire** :
coût par Go traité, par pipeline, par utilisateur du tableau de bord. On
l'obtient en **étiquetant** (tags) les ressources par équipe et par projet.

Règle d'or : **la donnée la moins chère est celle qu'on ne lit pas.** Un
`WHERE` bien placé et un `SELECT` de trois colonnes valent mieux qu'une
optimisation d'infrastructure.

## Fiabilité : SLO de données

| Objectif | Définition | Exemple |
|---|---|---|
| **fraîcheur** | la table a moins de N heures | gold disponible avant 7 h |
| **complétude** | toutes les partitions du jour existent | 28 jours en juillet |
| **exactitude** | les contrôles passent | somme par jour = somme par heure |
| **disponibilité** | le service répond | 99 % des requêtes BI < 10 s |

Sans SLO, personne ne sait si le pipeline est en panne ou simplement en retard.
Un bon indicateur de maturité : **sait-on répondre en cinq minutes à « la
table d'hier est-elle fausse, et depuis quand ? »**

## Migrer un cluster Hadoop

Le scénario le plus fréquent en entreprise : des centaines de jobs historiques,
et la volonté d'arrêter le cluster.

| Étape | Action | Piège |
|---|---|---|
| 1. Inventaire | lister jobs, entrées, sorties, fréquences, propriétaires | oublier les jobs orphelins mais critiques |
| 2. Valeur | classer par usage réel (qui lit la sortie ?) | migrer ce que personne ne lit |
| 3. Tri | supprimer / conserver / réécrire | tout réécrire « à l'identique » |
| 4. Ré-architecture | MapReduce → Spark SQL ou dbt ; Hive → Trino/BigQuery | reproduire les mêmes schémas par nostalgie |
| 5. Double exécution | ancien et nouveau en parallèle | comparer les **chiffres** |
| 6. Bascule | consommateurs pointés sur le nouveau | oublier les exports hors cluster |
| 7. Décommissionnement | arrêt des nœuds, archivage des données froides | garder des téraoctets « au cas où » |

L'étape 5 est exactement la méthode du cours : **comparer des totaux**. Sur
notre jeu, 1 891 714 requêtes et 28 jours doivent se retrouver à l'identique
après migration — sinon la nouvelle implémentation a changé une règle.

## La checklist de mise en production

1. Le pipeline est **idempotent** (rejouable sans doublon).
2. Chaque tâche a des **retries** et un **timeout**.
3. Les données sont en **Parquet**, **partitionnées**, compactées.
4. Les **tests de données** tournent à chaque exécution.
5. La **fraîcheur** est surveillée (SLO + alerte).
6. Les **secrets** ne sont pas dans le code.
7. Les accès suivent le **moindre privilège** ; le PII est identifié.
8. Les **coûts** sont étiquetés et suivis.
9. Le **lignage** permet de remonter à la source d'un chiffre.
10. Le **runbook** existe : que faire quand ça casse à 3 h du matin.

Un pipeline qui échoue à un de ces dix points n'est pas prêt, même s'il
produit le bon résultat aujourd'hui.

## À retenir

1. Une architecture de production = **couches + flux unique + contrats**, plus
   une colonne vertébrale transverse (IAM, lignage, monitoring, coûts).
2. **Managé par défaut**, Kubernetes quand il y a une raison, Hadoop sur site
   pour la continuité.
3. Gouvernance : catalogue, lignage, accès, PII, qualité — le **RGPD s'applique
   aux IP**.
4. FinOps : stockage, calcul, **egress** ; piloter le **coût unitaire**, pas la
   facture globale.
5. Des **SLO de données** (fraîcheur, complétude, exactitude) rendent l'état du
   pipeline lisible.
6. Migration Hadoop = inventaire → tri → ré-architecture → **double exécution
   avec comparaison de chiffres** → bascule → décommissionnement.
7. Dix points de checklist valent mieux qu'une architecture sur un slide.

---

> [← Précédent](20-streaming.md) · [Sommaire](../README.md) · [Suivant →](22-choisir-et-continuer.md)
